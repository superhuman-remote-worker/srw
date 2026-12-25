"""The Delete of a Job whose repository cannot go takes nothing.

On real PostgreSQL with the real Delete, the real Git client and the real clean-up of
a repository. The Git server itself, the VM controller and the snapshot store are faked.
"""
# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

import asyncio
import time
from types import SimpleNamespace
from uuid import uuid4

import httpx
import pytest

from orchestrator.services import gitea
from orchestrator.services.managed_repository_authority import (
    revoke_and_delete_managed_repository,
)
from tests.test_charged_vm_job_delete_real_postgres import (
    _an_ended_job,
    _base_db,  # noqa: F401
    _by_hand,
    _checkpoints_in_postgres,  # noqa: F401
    _conversation,
    _db_fixture,  # noqa: F401
    _has_talked,
    _schema_applied,  # noqa: F401
    charged_db,  # noqa: F401
    controller_settings,  # noqa: F401
    db,  # noqa: F401
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    profiled_idle_image_policy,  # noqa: F401
    runtime_schema,  # noqa: F401
    whole_schema,  # noqa: F401
)
from tests.test_vm_job_delete_asks_first_real_postgres import Person

GIT_AWAY = (503, "job_git_unreachable")
GIT_NEEDS_ADMIN = (409, "job_git_needs_admin")
KINDS = pytest.mark.parametrize("kind", ["container", "vm", "vm of the shared pool"])


class Git:
    """The Git server and its client. ``says``: "up", "away", "silent" or a status."""

    def __init__(self):
        self.says: str | int = "up"
        self.repositories: dict[str, str] = {}
        self.client = gitea.GiteaClient.__new__(gitea.GiteaClient)
        self.client._initialized = True
        self.client._url = "http://git.example"
        self.client._user = "srw"
        self.client._password = "it"
        self.client._client = httpx.AsyncClient(
            transport=httpx.MockTransport(self._answers)
        )

    async def _answers(self, request):
        if self.says == "away":
            raise httpx.ConnectError("no route", request=request)
        if self.says == "silent":
            await asyncio.sleep(3)
        elif self.says != "up":
            return httpx.Response(self.says)
        name, *key = request.url.path.removeprefix("/api/v1/repos/srw/").split("/")
        if name not in self.repositories:
            return httpx.Response(404)
        if request.method == "GET":
            return httpx.Response(
                200,
                json={
                    "name": name,
                    "owner": {"login": "srw"},
                    "description": self.repositories[name],
                },
            )
        if not key:
            del self.repositories[name]
        return httpx.Response(204)


async def _an_ended(db, monkeypatch, kind, *, named):
    """``named``: the row of the Job says which repository it has."""
    get_job = db.get_job
    if kind == "container":
        owner = await db.fetchval(
            "INSERT INTO jobs(description,status,execution_lane,context) "
            "VALUES('it','failed','pinned','{}') RETURNING id"
        )
        await _has_talked(db, owner)
        nothing = SimpleNamespace(vm_present=False, disk_present=False)
        person = Person(db, nothing, owner)
    else:
        lane = "pinned" if kind == "vm" else "stateless"
        owner, _controller, _reconciler, person = await _an_ended_job(
            db, monkeypatch, "failed", lane
        )
        await _has_talked(db, owner)
        person.talked = 1
    if not named:
        # ``Person`` gives every Job a repository.
        db.get_job = get_job
    git = Git()
    d = person.operations.dependencies
    d.gitea_client = git.client
    d.revoke_and_delete_managed_repository = revoke_and_delete_managed_repository
    return owner, person, git


async def _has_records(db, git, owner, what):
    """What a creation leaves that never came to the name in the row of the Job."""
    name = f"job-{str(owner)[:8]}"
    if what in ("asked for", "made"):
        intent = await db.reserve_managed_repository_creation_intent(
            repository_owner="srw",
            repo_name=name,
            authority_kind="job",
            authority_id=str(owner),
            project_id=None,
            access_mode="write",
        )
        marker = str(intent["intent_marker"])
        if what == "asked for":
            await db.fail_managed_repository_creation_intent(
                str(intent["id"]), failure_class="forge_create_or_adopt"
            )
        else:
            assert await db.mark_managed_repository_created(
                str(intent["id"]), intent_marker=marker
            )
            git.repositories[name] = git.client._repository_intent_description(marker)
        return
    await _by_hand(
        db,
        "INSERT INTO managed_repository_authorities(repository_owner,repo_name,"
        "authority_kind,authority_id,access_mode,clean_repo_url,public_key,"
        "public_key_fingerprint,private_key_ciphertext,forge_key_id,status) "
        "VALUES('srw',$2,'job',$1,'write','https://git.example/srw/it','key','print',"
        "'v1:it',CASE WHEN $3='provisioning' THEN NULL ELSE 91 END,$3)",
        owner,
        name,
        what,
    )
    git.repositories[name] = "it"


async def _records(db, owner):
    return [
        row["status"]
        for row in await db.fetch(
            "SELECT status FROM managed_repository_creation_intents "
            "WHERE authority_id=$1 UNION ALL "
            "SELECT status FROM managed_repository_authorities WHERE authority_id=$1",
            owner,
        )
    ]


@pytest.mark.asyncio
@KINDS
@pytest.mark.parametrize(
    "what", ["asked for", "made", "provisioning", "active", "revoking"]
)
async def test_a_repository_that_the_job_does_not_name_goes_with_it(
    charged_db, monkeypatch, kind, what
):
    """PostgreSQL does not let the row go before."""
    db = charged_db
    owner, person, git = await _an_ended(db, monkeypatch, kind, named=False)
    await _has_records(db, git, owner, what)

    assert await person.click() == "deleted"

    assert await db.get_job(str(owner)) is None
    assert person.took == ["snapshot"] and git.repositories == {}
    assert await _records(db, owner) in (["deleted"], ["revoked"])


@pytest.mark.asyncio
@KINDS
@pytest.mark.parametrize("what", ["asked for", "active"])
async def test_nothing_goes_while_git_is_away(charged_db, monkeypatch, kind, what):
    db = charged_db
    owner, person, git = await _an_ended(db, monkeypatch, kind, named=False)
    await _has_records(db, git, owner, what)
    records = await _records(db, owner)
    git.says = "away"

    await person.is_refused(GIT_AWAY)

    assert await _records(db, owner) == records
    git.says = "up"
    assert await person.click() == "deleted"
    assert git.repositories == {} and await _conversation(db, owner) == 0


@pytest.mark.asyncio
@KINDS
@pytest.mark.parametrize("why", ["marker", "git user"])
async def test_a_repository_that_git_will_not_give_up_keeps_the_whole_job(
    charged_db, monkeypatch, caplog, kind, why
):
    """Git answers, and the delete of the repository would fail at every click."""
    db = charged_db
    owner, person, git = await _an_ended(db, monkeypatch, kind, named=True)
    name = f"job-{str(owner)[:8]}"
    await _has_records(db, git, owner, "made")
    if why == "marker":
        git.repositories[name] = "The sums of the third quarter"
    else:
        git.client._user = "somebody"

    await person.is_refused(GIT_NEEDS_ADMIN)
    assert await person.click() == GIT_NEEDS_ADMIN

    assert person.took == [] and await _conversation(db, owner) == 1
    assert person.controller.vm_present is person.controller.disk_present
    assert person.controller.vm_present is (kind != "container")
    assert await db.fetchval("SELECT count(*) FROM jobs WHERE id=$1", owner) == 1
    assert await _records(db, owner) == ["created"]
    assert name in caplog.text and "WARNING" in caplog.text

    # What an administrator does about it.
    if why == "marker":
        del git.repositories[name]
    else:
        git.client._user = "srw"
    assert await person.click() == "deleted"
    assert git.repositories == {} and await _records(db, owner) == ["deleted"]


@pytest.mark.asyncio
@KINDS
@pytest.mark.parametrize("says", ["away", "silent", 500, 502, 301, 307, 401, 403])
async def test_a_job_with_its_repository_waits_for_git_too(
    charged_db, monkeypatch, caplog, kind, says
):
    db = charged_db
    monkeypatch.setattr(gitea, "_ANSWER_SECONDS", 0.2, raising=False)
    owner, person, git = await _an_ended(db, monkeypatch, kind, named=True)
    name = f"job-{str(owner)[:8]}"
    git.repositories[name] = "it"
    git.says = says

    began = time.monotonic()
    # A refused login does not pass by itself, nor does another name of the repository.
    by_itself = says in ("away", "silent", 500, 502)
    await person.is_refused(GIT_AWAY if by_itself else GIT_NEEDS_ADMIN)

    # Two clicks, and Git would have said something after three seconds.
    assert time.monotonic() - began < 3
    assert "WARNING" in caplog.text and name in caplog.text
    assert isinstance(says, str) or str(says) in caplog.text
    assert list(git.repositories) == [name]
    git.says = "up"
    assert await person.click() == "deleted"
    assert git.repositories == {}


@pytest.mark.asyncio
@KINDS
@pytest.mark.parametrize("git_is", ["without it", "not set up"])
async def test_git_need_not_have_the_repository(charged_db, monkeypatch, kind, git_is):
    db = charged_db
    owner, person, git = await _an_ended(db, monkeypatch, kind, named=True)
    if git_is == "not set up":
        git.client._url, git.client._initialized = "", False

    assert await person.click() == "deleted"
    assert await db.get_job(str(owner)) is None


@pytest.mark.asyncio
async def test_a_key_that_nobody_can_revoke_keeps_the_whole_job(
    charged_db, monkeypatch
):
    """Git was taken out of the installation. PostgreSQL keeps the row for that key."""
    db = charged_db
    owner, person, git = await _an_ended(db, monkeypatch, "container", named=False)
    await _has_records(db, git, owner, "active")
    url, git.client._url, git.client._initialized = git.client._url, "", False

    await person.is_refused(GIT_NEEDS_ADMIN)

    # Set up again, and empty.
    git.client._url, git.client._initialized = url, True
    git.repositories.clear()
    assert await person.click() == "deleted"


@pytest.mark.asyncio
@pytest.mark.parametrize("of", ["a parent", "a project"])
async def test_a_job_that_only_has_a_branch_does_not_wait_for_git(
    charged_db, monkeypatch, of
):
    """The branch may stay. The Delete says so in the log only."""
    db = charged_db
    owner, person, git = await _an_ended(db, monkeypatch, "container", named=False)
    get_job = db.get_job

    async def with_a_branch(job_id):
        job = await get_job(job_id)
        whose = "parent_job_id" if of == "a parent" else "project_id"
        return job and {
            **job,
            whose: str(uuid4()),
            "repo_name": "it",
            "branch_name": "its",
        }

    db.get_job = with_a_branch
    git.says = "away"

    assert await person.click() == "deleted"
    assert not await db.fetchval("SELECT count(*) FROM jobs WHERE id=$1", owner)
