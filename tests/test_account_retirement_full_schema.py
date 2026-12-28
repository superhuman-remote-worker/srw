"""Account retirement over the full schema (WP8, personal_memory.md §4.9).

* After a retirement there is no user row, no personal memory mirror row, no
  session thread, no forge account and no personal project with its vault;
  a datasource the user created no longer blocks the user row.
* A user with a running session has it ended before any session is deleted.
* A run stopped after any step is finished by the sweeper.
* The project deletion lifts the default-project refusal for an account
  retirement and nothing else.

Runs the full schema on a real PostgreSQL; the thread End flow, the job
cancel, the forge and everything outside the store are fakes that act on the
same rows as the real ones.
"""

from __future__ import annotations

from types import SimpleNamespace
from uuid import UUID, uuid4

import pytest
from fastapi import HTTPException

from orchestrator.services import account_retirement as ar
from tests import test_manifest_native_full_schema as full_schema
from tests.test_project_delete_refusal_full_schema import Outside

database = full_schema.database
postgres_url = full_schema.postgres_url


class Forge:
    is_initialized = True

    def __init__(self, login="ann-forge"):
        self.login = login
        self.deleted: list[tuple[str, bool]] = []
        self.fail = False

    async def find_user_by_subject(self, sub):
        return self.login if sub else None

    async def delete_user(self, login, *, purge=True):
        if self.fail:
            return False
        self.deleted.append((login, purge))
        return True


async def _person(database):
    user, default = await database.create_user_with_default_project(
        f"ann-{uuid4().hex[:6]}"
    )
    user_id = str(user["id"])
    project_id = str(default["id"])
    await database.execute(
        "UPDATE users SET is_approved=TRUE, keycloak_sub=$2 WHERE id=$1",
        user["id"],
        f"sub-{uuid4().hex[:8]}",
    )
    members = await database.fetchval(
        "SELECT count(*) FROM project_members WHERE project_id=$1 AND user_id=$2",
        default["id"],
        user["id"],
    )
    if not members:
        await database.add_project_member(project_id, user_id, "owner")
    vault = f"project-{project_id[:8]}-knowledge"
    await database.execute(
        "INSERT INTO project_repositories(project_id,name,repo_url,is_managed,role) "
        "VALUES($1,$2,'https://git.invalid/vault.git',TRUE,'knowledge')",
        default["id"],
        vault,
    )
    await database.execute(
        "INSERT INTO agent_memories(project_id, user_id, name, path, content) "
        "VALUES($1, $2, 'Your notes', 'memory/MEMORY.md', '## About the user\n- Ann\n')",
        default["id"],
        user["id"],
    )
    await database.execute(
        "INSERT INTO datasources(name,type,created_by) VALUES('ann notes','postgresql',$1)",
        user["id"],
    )
    threads = []
    for status in ("active", "ended"):
        threads.append(
            str(
                await database.fetchval(
                    "INSERT INTO threads(user_id,project_id,title,status,execution_lane) "
                    "VALUES($1,$2,'talk',$3,'stateless') RETURNING id",
                    user["id"],
                    default["id"],
                    status,
                )
            )
        )
    job = await database.fetchval(
        "INSERT INTO jobs(description,project_id,user_id,status) "
        "VALUES('work',$1,$2,'processing') RETURNING id",
        default["id"],
        user["id"],
    )
    return SimpleNamespace(
        user_id=user_id, project_id=project_id, vault=vault, threads=threads, job=job
    )


def _deps(database, monkeypatch, forge, calls):
    outside = Outside(monkeypatch)

    async def end_thread_flow(
        thread_id,
        thread,
        *,
        permanent,
        force,
        abandon_uploads,
        ahead_of_permanent_delete=False,
        leave_another_claim=False,
    ):
        # The soft End is always on its way to the permanent Delete.
        assert ahead_of_permanent_delete is not permanent
        # Nobody would read a refusal of these deletes.
        assert leave_another_claim is permanent
        calls.append(("end", thread_id, permanent))
        if permanent:
            await database.execute("DELETE FROM threads WHERE id=$1", UUID(thread_id))
        else:
            await database.execute(
                "UPDATE threads SET status='ended', ended_at=now() WHERE id=$1",
                UUID(thread_id),
            )

    async def cancel_job(job_id, *, job):
        calls.append(("cancel", job_id))
        await database.execute(
            "UPDATE jobs SET status='cancelled' WHERE id=$1", UUID(job_id)
        )

    async def prepare_cloud_revoke(user_id):
        async def revoke():
            calls.append(("revoke", user_id))

        return revoke

    return (
        ar.RetirementDependencies(
            store=database,
            forge=forge,
            end_thread_flow=end_thread_flow,
            cancel_job=cancel_job,
            prepare_cloud_revoke=prepare_cloud_revoke,
            project_dependencies=lambda: outside.dependencies(database),
        ),
        outside,
    )


async def _gone(database, person):
    assert await database.get_user(person.user_id) is None
    assert not await database.fetchval(
        "SELECT count(*) FROM agent_memories WHERE user_id=$1", UUID(person.user_id)
    )
    assert not await database.fetchval(
        "SELECT count(*) FROM threads WHERE id = ANY($1::uuid[])",
        [UUID(t) for t in person.threads],
    )
    assert await database.get_project(person.project_id) is None


@pytest.mark.asyncio
async def test_everything_of_the_account_goes(database, monkeypatch):
    person = await _person(database)
    forge, calls = Forge(), []
    deps, outside = _deps(database, monkeypatch, forge, calls)

    status = await ar.retire_account(person.user_id, requested_by=None, deps=deps)

    assert status["status"] == "retired", status
    await _gone(database, person)
    assert forge.deleted == [("ann-forge", True)]
    assert f"repo:{person.vault}" in outside.calls
    assert ("revoke", person.user_id) in calls
    assert ("cancel", str(person.job)) in calls
    row = await database.get_user_retirement(person.user_id)
    assert row["step"] == "done" and row["completed_at"] is not None
    assert str(row["personal_project_id"]) == person.project_id


@pytest.mark.asyncio
async def test_a_running_session_is_ended_before_any_is_deleted(database, monkeypatch):
    person = await _person(database)
    calls: list = []
    deps, _ = _deps(database, monkeypatch, Forge(), calls)
    await ar.retire_account(person.user_id, requested_by=None, deps=deps)
    ends = [
        (tid, permanent)
        for kind, tid, *rest in calls
        if kind == "end"
        for permanent in rest
    ]
    first_permanent = next(i for i, (_t, p) in enumerate(ends) if p)
    assert (person.threads[0], False) in ends[:first_permanent]


@pytest.mark.asyncio
@pytest.mark.parametrize("step", [s for s in ar.STEPS if s != "done"])
async def test_a_run_stopped_at_any_step_is_finished_by_the_sweeper(
    database, monkeypatch, step
):
    person = await _person(database)
    deps, _ = _deps(database, monkeypatch, Forge(), [])
    real = ar._STEP_RUNNERS[step]
    failed = []

    async def fail_once(row, deps_):
        if not failed:
            failed.append(step)
            raise RuntimeError("stopped here")
        return await real(row, deps_)

    monkeypatch.setitem(ar._STEP_RUNNERS, step, fail_once)
    first = await ar.retire_account(person.user_id, requested_by=None, deps=deps)
    assert first["status"] == "retiring" and first["step"] == step
    assert "stopped here" in first["last_error"]

    await database.execute(
        "UPDATE user_retirements SET next_attempt_at=now()-interval '1 second' "
        "WHERE user_id=$1",
        UUID(person.user_id),
    )
    assert await ar.sweep_retirements(deps=deps) == 1
    assert (await database.get_user_retirement(person.user_id))["step"] == "done"
    await _gone(database, person)


@pytest.mark.asyncio
async def test_it_starts_by_suspending_and_refuses_retiring_oneself(
    database, monkeypatch
):
    person = await _person(database)
    forge = Forge()
    forge.fail = True
    deps, _ = _deps(database, monkeypatch, forge, [])
    with pytest.raises(HTTPException) as refused:
        await ar.begin_retirement(
            person.user_id, requested_by=person.user_id, deps=deps
        )
    assert refused.value.status_code == 409

    status = await ar.retire_account(person.user_id, requested_by=None, deps=deps)
    assert (
        status["step"] == "forge_account" and "did not delete" in status["last_error"]
    )
    user = await database.get_user(person.user_id)
    assert user["is_approved"] is False, "suspended first, nothing new starts"
    again = await ar.begin_retirement(person.user_id, requested_by=None, deps=deps)
    assert again["step"] == "forge_account", "a second request changes nothing"


@pytest.mark.asyncio
async def test_a_protected_forge_account_is_left_in_place(database, monkeypatch):
    person = await _person(database)

    class Protected(Forge):
        async def delete_user(self, login, *, purge=True):
            return "protected"

    deps, _ = _deps(database, monkeypatch, Protected(), [])
    status = await ar.retire_account(person.user_id, requested_by=None, deps=deps)
    assert status["status"] == "retired"


@pytest.mark.asyncio
async def test_the_default_project_refusal_is_lifted_for_retirement_only(database):
    person = await _person(database)
    with pytest.raises(HTTPException) as refused:
        await database.begin_project_deletion(person.project_id)
    assert refused.value.status_code == 400
    assert await database.get_project(person.project_id) is not None
    decided = await database.begin_project_deletion(
        person.project_id, account_retirement=True
    )
    assert decided is not None
    assert (await database.get_project(person.project_id))["deletion_requested_at"]
