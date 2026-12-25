"""The Delete of a Job whose VM has a charge goes by who works, not by names.

On real PostgreSQL with the real Delete, Cancel, "delete VM" and recovery store. The
VM controller, SSH, the snapshot store and the repository server are faked. What a
Delete asks about an earlier VM or a kept disk is in
``test_vm_job_delete_asks_first_real_postgres``.
"""
# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

import json
from types import SimpleNamespace
from uuid import uuid4

import pytest

import tests.test_vm_resource_job_runtime_real_postgres as job_runtime
from orchestrator.services.vm_creation_resume import resume_pending_creation
from orchestrator.services.vm_creation_retry_store import VMCreationRetryStore
from orchestrator.services.vm_idle_lifecycle import VMIdleLifecycleStore
from orchestrator.services.vm_resource_waiter_maintenance import (
    VMResourceWaiterMaintenance,
)
from orchestrator.services.vm_workspace_recovery_store import VMWorkspaceRecoveryStore
from shared.vm_creation_issuance import canonical_configuration_digest
from shared.vm_creation_retry import canonical_request_digest
from tests.test_job_vm_final_save_real_postgres import (
    _all_admissions,
    _background,
    _base_db,  # noqa: F401
    _context,
    _db_fixture,  # noqa: F401
    _schema_applied,  # noqa: F401
    _set_status,
    charged_db,  # noqa: F401
    controller_settings,  # noqa: F401
    db,  # noqa: F401
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    profiled_idle_image_policy,  # noqa: F401
    runtime_schema,  # noqa: F401
    whole_schema,  # noqa: F401
)
from tests.test_refused_vm_job_delete_real_postgres import (
    LANES,
    _asleep,
    _checkpoints_in_postgres,  # noqa: F401
    _conversation,
    _has_talked,
    _resume,
)
from tests.test_vm_job_delete_asks_first_real_postgres import (
    CANCEL_FIRST,
    IN_USE,
    LEFT_OPEN,
    NEEDS_AN_UPDATE,
    VM_NEEDS_AN_UPDATE,
    ControllerFake,
    Person,
    _agent,
    _delete_vm_was_left,
    _deletes_vm,
    _runs,
    _silent,
    _start,
)
from tests.test_vm_never_issued_job_terminal_real_postgres import (
    actual_archive,
    environment,
    waiter,
)

VM_NOT_CHECKED = (503, "vm_check_failed")
RECOVERY_PAUSED = (409, "vm_recovery_paused")
DELETE_VM_LEFT = (409, "job_vm_delete_left_open")
IS_GIVEN_UP = (503, "job_cancelled_vm_not_given_up")
VM_NOT_MADE = (409, "job_vm_not_made")
CREATION_STOPPED = (409, "job_vm_creation_stopped")
# On the shared pool, where nobody gives the VM of a cancelled Job back.
VM_NOT_MADE_LET_IT_END = (409, "job_vm_not_made_let_it_end")
CREATION_STOPPED_LET_IT_END = (409, "job_vm_creation_stopped_let_it_end")
SWITCH = pytest.mark.parametrize("switch", ["false", "true"])


async def _on(db, owner, lane):
    """Move the Job to the shared pool, where no agent is assigned."""
    if lane == "stateless":
        await db.execute(
            "UPDATE jobs SET execution_lane='stateless',assigned_agent_id=NULL "
            "WHERE id=$1",
            owner,
        )
        await db.execute(
            "INSERT INTO run_queue(unit_id,unit_kind,state) "
            "VALUES($1,'worker_batch','done') ON CONFLICT DO NOTHING",
            owner,
        )


async def _an_ended_job(db, monkeypatch, status, lane="pinned"):
    owner, controller, reconciler = await _runs(db, monkeypatch, status)
    await _on(db, owner, lane)
    return owner, controller, reconciler, Person(db, controller, owner, talked=0)


async def _marks(db, owner, key, value):
    await db.execute(
        "UPDATE jobs SET context=jsonb_set(context,ARRAY[$2::text],$3::jsonb) "
        "WHERE id=$1",
        owner,
        key,
        json.dumps(value),
    )


async def _access(
    db, owner, controller, *, minutes, kind="ide", claimant=None, of_another_vm=False
):
    """Somebody has the VM open, or had it when the lease ran out."""
    await db.execute(
        "INSERT INTO vm_idle_access_leases(owner_kind,owner_id,provision_generation,"
        "vm_uid,kind,claimed_by,acquired_at,expires_at,max_expires_at) "
        "VALUES('job',$1,$2::text::uuid,$3::text::uuid,$4,$5,now()-interval '2 hours',"
        "now()+make_interval(mins=>$6),now()+interval '1 day')",
        owner,
        str(uuid4()) if of_another_vm else controller.identity["generation"],
        str(uuid4()) if of_another_vm else controller.identity["vm_uid"],
        kind,
        claimant or f"{uuid4()}:{uuid4()}",
        minutes,
    )


EDITOR_OPEN = (503, "job_editor_open")


async def _open_connections(db, owner):
    return await db.fetchval(
        "SELECT count(*) FROM vm_idle_access_leases "
        "WHERE owner_id=$1 AND closed_at IS NULL",
        owner,
    )


async def _claim(db, owner, *, seconds):
    """An approval, or a report of the Job's end, is being worked on."""
    now = await db.fetchval("SELECT extract(epoch FROM clock_timestamp())::float8")
    claim = {"version": 1, "claim_id": str(uuid4()), "expires_epoch": now + seconds}
    await _marks(db, owner, "_completion_control_claim", claim)


# --- what does not count -----------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["failed", "completed", "cancelled"])
@pytest.mark.parametrize("agent", ["idle", "next_job", "offline", "gone"])
async def test_the_name_of_the_last_agent_does_not_hold_the_delete(
    charged_db, monkeypatch, status, agent
):
    db = charged_db
    owner, _controller, reconciler, person = await _an_ended_job(
        db, monkeypatch, status
    )
    if agent == "next_job":
        other = await db.fetchval(
            "INSERT INTO jobs(description,status) VALUES('next','created') RETURNING id"
        )
        await db.execute("UPDATE agents SET status='working',current_job_id=$1", other)
    elif agent == "offline":
        # It died, and its row keeps the Job for days.
        await db.execute("UPDATE agents SET status='offline',current_job_id=$1", owner)
    elif agent == "gone":
        await db.execute("DELETE FROM agents")

    await person.gets_through(reconciler, clicks=1)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "lane,status",
    [
        ("pinned", "failed"),
        ("pinned", "completed"),
        ("pinned", "cancelled"),
        ("stateless", "failed"),
        ("stateless", "completed"),
    ],
)
@pytest.mark.parametrize("left", ["editor", "ssh", "claim", "approved"])
async def test_what_somebody_left_behind_does_not_hold_the_delete(
    charged_db, monkeypatch, status, left, lane
):
    db = charged_db
    owner, controller, reconciler, person = await _an_ended_job(
        db, monkeypatch, status, lane
    )
    if left == "editor":
        await _access(db, owner, controller, minutes=-5)
        await _access(
            db,
            owner,
            controller,
            minutes=-5,
            claimant=f"{uuid4()}:operation:{uuid4()}:{uuid4()}",
        )
    elif left == "ssh":
        await _access(db, owner, controller, minutes=-5, kind="ssh")
    elif left == "claim":
        await _claim(db, owner, seconds=-5)
    else:
        marker = {
            "version": 1,
            "source": "approve",
            "provision_generation": controller.identity["generation"],
        }
        await _marks(db, owner, "_job_terminal_vm_cleanup", marker)

    await person.gets_through(reconciler, clicks=1)

    assert not await db.fetchval(
        "SELECT count(*) FROM vm_idle_access_leases "
        "WHERE owner_id=$1 AND closed_at IS NULL",
        owner,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["paused", "failed", "cancelled"])
@pytest.mark.parametrize("moment", ["first", "last"])
async def test_a_resume_while_a_pinned_job_is_cleaned_up_wins(
    charged_db, monkeypatch, status, moment
):
    """``last``: when all that the clean-up goes by has been read."""
    db = charged_db
    owner, controller, _reconciler, person = await _an_ended_job(
        db, monkeypatch, status
    )
    work = person.operations.dependencies
    on, name = (
        (work, "archive_and_cleanup_workspace")
        if moment == "first"
        else (controller, "capture_vm_teardown_identity")
    )
    go_on, resumes = getattr(on, name), []

    async def after_a_resume(*args, **kwargs):
        if not resumes:
            text = {"queued_feedback": "one more page"}
            resumes.append(await db.queue_job_for_resume(str(owner), text))
        return await go_on(*args, **kwargs)

    monkeypatch.setattr(on, name, after_a_resume)
    before = await _all_admissions(db, owner)

    assert await person.click() == (409, "job_running")

    assert resumes == [True]
    assert (await db.get_job(str(owner)))["status"] == "paused"
    assert (await _context(db, owner))["queued_feedback"] == "one more page"
    assert controller.vm_present and controller.disk_present and person.took == []
    assert await _all_admissions(db, owner) == before


async def _recovery(db, owner, phase):
    """The VM of the Job was lost, and the Job is held until it is back."""
    async with db.acquire() as conn, conn.transaction():
        await conn.execute("SET LOCAL session_replication_role=replica")
        recovery = await conn.fetchval(
            "INSERT INTO vm_workspace_recoveries(owner_kind,owner_id,"
            "workspace_contract_digest,cluster_name,phase,reason_code,"
            "provision_generation,namespace,vm_uid,prior_vmi_uid,prior_launcher_uid,"
            "root_pvc_uid) VALUES('job',$1,'d','c',$2,'workspace_runtime_not_ready',"
            "gen_random_uuid(),'ns',gen_random_uuid(),gen_random_uuid(),"
            "gen_random_uuid(),gen_random_uuid()) RETURNING id",
            owner,
            phase,
        )
        await conn.execute(
            "INSERT INTO vm_workspace_recovery_jobs(recovery_id,job_id,"
            "prior_queue_state,prior_job_status,participation) "
            "VALUES($1,$2,'non_worker','processing',$3)",
            recovery,
            owner,
            "attention" if phase == "paused_attention" else "held",
        )


@pytest.mark.asyncio
@LANES
@pytest.mark.parametrize("kind", ["ide", "ssh"])
async def test_an_old_lease_of_a_vm_without_a_record_does_not_hold_the_delete(
    charged_db, monkeypatch, kind, lane
):
    """That VM was made before its creations were recorded. Nothing closes the lease
    any more, and nobody can use it."""
    db = charged_db
    owner, controller, reconciler, person = await _an_ended_job(
        db, monkeypatch, "failed", lane
    )
    await _access(db, owner, controller, minutes=-5, kind=kind, of_another_vm=True)

    await person.gets_through(reconciler, clicks=1)

    assert not await db.fetchval(
        "SELECT count(*) FROM vm_idle_access_leases "
        "WHERE owner_id=$1 AND closed_at IS NULL",
        owner,
    )


# --- who works in the VM -----------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "lane,status",
    [
        ("pinned", "failed"),
        ("pinned", "completed"),
        ("pinned", "cancelled"),
        ("pinned", "paused"),
        ("stateless", "failed"),
        ("stateless", "completed"),
    ],
)
@pytest.mark.parametrize("who", ["agent", "editor", "claim", "recovery", "attention"])
async def test_who_works_in_the_vm_holds_the_delete_before_it_takes_anything(
    charged_db, monkeypatch, status, who, lane
):
    db = charged_db
    if status == "paused":
        owner, controller, reconciler = await _runs(db, monkeypatch, status)
        person = Person(db, controller, owner)
    else:
        owner, controller, reconciler, person = await _an_ended_job(
            db, monkeypatch, status, lane
        )
    if who == "agent":
        await db.execute("DELETE FROM agents")
        await _agent(db, works_on=owner)
    elif who == "editor":
        # Connected, which is an operation of the IDE. Its tab stays open too.
        await _access(db, owner, controller, minutes=5)
        await _access(
            db,
            owner,
            controller,
            minutes=5,
            claimant=f"{uuid4()}:operation:{uuid4()}:{uuid4()}",
        )
    elif who == "claim":
        await _claim(db, owner, seconds=600)
    else:
        await _recovery(
            db, owner, "paused_attention" if who == "attention" else "recovering"
        )

    # A recovery that is paused does not end by itself, and an editor is closed by
    # the person.
    await person.is_refused(
        {"attention": RECOVERY_PAUSED, "editor": EDITOR_OPEN}.get(who, IN_USE)
    )
    assert await _open_connections(db, owner) == (2 if who == "editor" else 0)

    # They are done.
    await db.execute("UPDATE agents SET status='ready',current_job_id=NULL")
    await db.execute(
        "UPDATE vm_idle_access_leases SET expires_at=now() WHERE owner_id=$1", owner
    )
    await db.execute(
        "UPDATE jobs SET context=context-'_completion_control_claim' WHERE id=$1", owner
    )
    async with db.acquire() as conn, conn.transaction():
        await conn.execute("SET LOCAL session_replication_role=replica")
        await conn.execute("DELETE FROM vm_workspace_recovery_jobs")
        await conn.execute("DELETE FROM vm_workspace_recoveries")
    await person.gets_through(reconciler, clicks=1)


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["ide", "ssh"])
@pytest.mark.parametrize(
    "lane,status",
    [("pinned", "failed"), ("pinned", "paused"), ("stateless", "completed")],
)
async def test_an_open_connection_is_closed_by_the_delete(
    charged_db, monkeypatch, status, lane, kind
):
    """Whoever deletes a Job has decided about its files too."""
    db = charged_db
    if status == "paused":
        owner, controller, reconciler = await _runs(db, monkeypatch, status)
        person = Person(db, controller, owner)
    else:
        owner, controller, reconciler, person = await _an_ended_job(
            db, monkeypatch, status, lane
        )
    await _access(db, owner, controller, minutes=5, kind=kind)

    await person.gets_through(reconciler, clicks=1)

    assert await _open_connections(db, owner) == 0


@pytest.mark.asyncio
@SWITCH
async def test_a_paused_recovery_names_no_way_out_that_leads_to_an_update(
    charged_db, monkeypatch, switch
):
    """The Delete works after the Cancel only when somebody gives the VM back."""
    db = charged_db
    monkeypatch.setenv("VM_JOB_CANCEL_RETENTION_ENABLED", switch)
    owner, controller, _reconciler = await _runs(db, monkeypatch, "paused")
    await _on(db, owner, "stateless")
    await _recovery(db, owner, "paused_attention")
    person = Person(db, controller, owner)
    if switch == "false":
        await person.is_refused(VM_NEEDS_AN_UPDATE)
        return
    await person.is_refused(CANCEL_FIRST)

    assert (await db.cancel_stateless_job(str(owner)))[0]

    await db.refuse_a_delete_that_cannot_finish(str(owner))


@pytest.mark.asyncio
@LANES
async def test_who_comes_when_the_vm_is_gone_keeps_the_rest(
    charged_db, monkeypatch, lane
):
    """The row would stay, so snapshot and repository stay too."""
    db = charged_db
    owner, _controller, reconciler, person = await _an_ended_job(
        db, monkeypatch, "failed", lane
    )
    archive = person.operations.dependencies.archive_and_cleanup_workspace

    async def then_an_agent_comes(*args, **kwargs):
        await archive(*args, **kwargs)
        await db.execute("DELETE FROM agents")
        await _agent(db, works_on=owner)

    person.operations.dependencies.archive_and_cleanup_workspace = then_an_agent_comes
    assert await person.click() == IN_USE
    assert person.took == []

    person.operations.dependencies.archive_and_cleanup_workspace = archive
    await db.execute("UPDATE agents SET status='ready',current_job_id=NULL")
    await person.gets_through(reconciler, clicks=1)


# --- a VM that is being put to sleep -----------------------------------------


@pytest.mark.asyncio
@SWITCH
@LANES
@pytest.mark.parametrize(
    "status", ["waiting_for_reply", "cancelled", "failed", "completed"]
)
async def test_a_job_whose_vm_is_being_put_to_sleep_loses_nothing(
    charged_db, monkeypatch, lane, status, switch
):
    """The idle release has begun and the VM is still up. The Delete cancels a Job
    that waits and lets the release finish. Until then it takes nothing."""
    db = charged_db
    monkeypatch.setenv("VM_JOB_CANCEL_RETENTION_ENABLED", switch)
    waits = (
        job_runtime.charged_pinned_idle_wait
        if lane == "pinned"
        else job_runtime.charged_idle_wait
    )
    policy, retry, _admitted, episode, identity = await waits(db, monkeypatch)
    monkeypatch.setenv(
        "VM_RESOURCE_ADMISSION_CONFIG", json.dumps(policy.policy_document)
    )
    owner = retry["job_id"]
    assert await VMIdleLifecycleStore(db).admit_release(
        str(owner),
        episode_id=episode.episode_id,
        revision=episode.revision,
        identity=identity,
    )
    controller = ControllerFake(identity)
    controller.vmi_uid = identity["vmi_uid"]
    _start(db, controller)
    await _has_talked(db, owner)
    if status == "cancelled" and lane == "pinned":
        assert await db.linearize_pinned_cancel(
            str(owner), expected_status="waiting_for_reply"
        )
    elif status == "cancelled":
        assert (await db.cancel_stateless_job(str(owner)))[0]
    elif status != "waiting_for_reply":
        await _set_status(db, owner, status)

    talked = await _conversation(db, owner)
    person = Person(db, controller, owner, talked=talked)
    for _ in range(2):
        assert await person.click() == IN_USE

    ended = "cancelled" if status == "waiting_for_reply" else status
    assert (await db.get_job(str(owner)))["status"] == ended
    assert person.took == [] and await _conversation(db, owner) == talked
    assert controller.deletes == []
    assert controller.vm_present and controller.disk_present


# --- a Cancel that leaves the VM running -------------------------------------


@pytest.mark.asyncio
async def test_a_cancelled_job_of_the_shared_pool_whose_vm_runs_on_loses_nothing(
    charged_db, monkeypatch
):
    """Without ``vmJobCancelRetention`` nobody gives that VM back."""
    db = charged_db
    monkeypatch.setenv("VM_JOB_CANCEL_RETENTION_ENABLED", "false")
    owner, controller, reconciler = await _runs(db, monkeypatch, "paused")
    await _on(db, owner, "stateless")
    assert (await db.cancel_stateless_job(str(owner)))[0]

    await Person(db, controller, owner).is_refused(VM_NEEDS_AN_UPDATE)

    await _background(db, controller, owner, reconciler)
    assert controller.vm_present
    talked = await _conversation(db, owner)
    await Person(db, controller, owner, talked=talked).is_refused(VM_NEEDS_AN_UPDATE)


@pytest.mark.asyncio
async def test_with_the_switch_the_cancelled_job_is_not_told_to_wait_for_an_update(
    charged_db, monkeypatch
):
    """The Cancel gives the VM back then, and the Delete waits for that."""
    db = charged_db
    monkeypatch.setenv("VM_JOB_CANCEL_RETENTION_ENABLED", "true")
    owner, _controller, _reconciler = await _runs(db, monkeypatch, "paused")
    await _on(db, owner, "stateless")
    assert (await db.cancel_stateless_job(str(owner)))[0]

    await db.refuse_a_delete_that_cannot_finish(str(owner))

    # What the Cancel began then goes on when the switch is off.
    async with db.acquire() as conn, conn.transaction():
        await conn.execute("SET LOCAL session_replication_role=replica")
        await conn.execute(
            "INSERT INTO vm_workspace_cleanup_admissions(id,owner_kind,owner_id,"
            "source,request_id,intent_digest) "
            "VALUES($1,'job',$2,'job_terminal_vm_release',$3,'sha256:the_cancel')",
            uuid4(),
            owner,
            uuid4(),
        )
    monkeypatch.setenv("VM_JOB_CANCEL_RETENTION_ENABLED", "false")
    await db.refuse_a_delete_that_cannot_finish(str(owner))


@pytest.mark.asyncio
@SWITCH
async def test_a_cancel_does_not_finish_a_delete_vm_that_was_left(
    charged_db, monkeypatch, tmp_path, switch
):
    """Its guest is silent. Neither text may say that a click finishes it."""
    db = charged_db
    monkeypatch.setenv("VM_JOB_CANCEL_RETENTION_ENABLED", switch)
    owner, controller, reconciler = await _silent(
        db, monkeypatch, "paused", charged=True
    )
    await _on(db, owner, "stateless")
    await _deletes_vm(db, controller, owner)
    assert (await db.cancel_stateless_job(str(owner)))[0]
    await _background(db, controller, owner, reconciler)
    await _delete_vm_was_left(db, owner)

    person = Person(db, controller, owner, talked=await _conversation(db, owner))
    await person.is_refused(DELETE_VM_LEFT)
    assert await _resume(db, owner, tmp_path) == LEFT_OPEN


@pytest.mark.asyncio
@SWITCH
@pytest.mark.parametrize("status", ["paused", "waiting_for_reply", "cancelled"])
@pytest.mark.parametrize("then", ["delete", "resume"])
async def test_a_second_delete_vm_finishes_the_one_that_was_left(
    charged_db, monkeypatch, tmp_path, switch, status, then
):
    """Both texts say so. The controller was away the first time, the guest answers."""
    db = charged_db
    monkeypatch.setenv("VM_JOB_CANCEL_RETENTION_ENABLED", switch)
    owner, controller, reconciler = await _runs(db, monkeypatch, "paused")
    await _on(db, owner, "stateless")
    controller.accepts = False
    await _deletes_vm(db, controller, owner)
    controller.accepts = True
    if status == "cancelled":
        assert (await db.cancel_stateless_job(str(owner)))[0]
    else:
        await _set_status(db, owner, status)
    await _delete_vm_was_left(db, owner)
    talked = await _conversation(db, owner)
    person = Person(db, controller, owner, talked=talked)
    await person.is_refused(DELETE_VM_LEFT)
    assert await _resume(db, owner, tmp_path) == LEFT_OPEN

    await _deletes_vm(db, controller, owner)

    if then == "resume":
        if status == "cancelled":
            # The Cancel waited for that VM too. It ends in the background.
            assert await person.operations.wait_for_stateless_cancel_settle(
                str(owner), timeout_seconds=5
            )
        assert await _resume(db, owner, tmp_path) == "queued"
        return
    answer = await person.click()
    if answer != "deleted":
        assert answer[0] == 503
        await _background(db, controller, owner, reconciler)
        answer = await person.click()
    assert answer == "deleted"
    assert await db.get_job(str(owner)) is None
    assert not controller.vm_present and not controller.disk_present


# --- a Job that waits for its first VM ---------------------------------------


async def _waits_for_its_first_vm(db, monkeypatch, lane):
    """Its creation is admitted and there is no room yet. Nothing was sent."""
    policy, inventory, _, _ = await environment(db)
    retry = await waiter(db, policy, inventory, lane=lane)
    owner = retry["job_id"]
    context = json.loads(
        await db.fetchval("SELECT context FROM jobs WHERE id=$1", owner)
    )
    request = {**retry["canonical_request"], "network_tier": " restricted "}
    context["vm"].update(
        status="waiting_creation_configuration",
        provision_attempts=0,
        identity_authenticated=False,
        identity_provision_generation=None,
        vm_uid=None,
        rootdisk_pvc_uid=None,
        preparation_request=None,
        workspace_storage=None,
        creation_preflight={
            "version": 1,
            "request_id": str(retry["request_id"]),
            "job_id": str(owner),
            "request": request,
            "request_digest": canonical_request_digest(request),
            "state": "admitted",
            "revision": 1,
            "attempt": 0,
            "execution_id": str(retry["execution_id"]),
            "execution_revision": retry["execution_revision"],
            "execution_generation": retry["execution_generation"],
            "admission_deadline": retry["admission_deadline"].isoformat(),
            "expected_pvc_uid": None,
        },
    )
    await db.execute(
        "UPDATE jobs SET status='created',context=$2::jsonb WHERE id=$1",
        owner,
        json.dumps(context),
    )
    if lane == "stateless":
        await db.execute(
            "INSERT INTO run_queue(unit_id,unit_kind,state) "
            "VALUES($1,'worker_batch','queued') ON CONFLICT (unit_id) DO NOTHING",
            owner,
        )
    await _has_talked(db, owner)
    monkeypatch.setenv(
        "VM_RESOURCE_ADMISSION_CONFIG", json.dumps(policy.policy_document)
    )
    archive, vm = actual_archive(db, VMWorkspaceRecoveryStore(db), monkeypatch)
    vm.vm_present = vm.disk_present = False
    person = Person(db, vm, owner)
    person.operations.dependencies.archive_and_cleanup_workspace = archive

    async def maintenance():
        """The passes that look at every creation that waits."""
        request_id = str(retry["request_id"])
        seen = await VMResourceWaiterMaintenance(policy).maintain(request_id=request_id)
        if seen["action"] == "cancelled":
            await VMCreationRetryStore(db).settle_never_issued(request_id=request_id)
        return seen

    async def admits():
        """There is room for it now, and nothing is sent yet."""
        request_id = str(retry["request_id"])
        assert (await policy.admit(request_id=request_id))["action"] == "admitted"
        return request_id

    maintenance.admits = admits
    return owner, person, maintenance


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["created", "paused", "cancelled"])
async def test_a_job_of_the_shared_pool_that_never_started_is_deleted(
    db, monkeypatch, status
):
    """The first click gives its VM up, the second takes the rest."""
    owner, person, maintenance = await _waits_for_its_first_vm(
        db, monkeypatch, "stateless"
    )
    if status == "cancelled":
        assert (await db.cancel_stateless_job(str(owner)))[0]
    else:
        await _set_status(db, owner, status)

    # It is cancelled now, and the answer says so.
    assert await person.click() == IS_GIVEN_UP
    assert (await db.get_job(str(owner)))["status"] == "cancelled"
    assert await person.click() == IS_GIVEN_UP
    assert person.took == [] and await _conversation(db, owner) == 1
    assert (await maintenance())["action"] == "cancelled"

    assert await person.click() == "deleted"
    assert await db.get_job(str(owner)) is None
    assert person.took == ["snapshot", "repository"]
    assert all(outcome for _source, outcome in await _all_admissions(db, owner))


async def _by_hand(db, sql, *args):
    async with db.acquire() as conn, conn.transaction():
        await conn.execute("SET LOCAL session_replication_role=replica")
        await conn.execute(sql, *args)


async def _was_asked_without_room_admission(db, owner):
    """``creationRetryEnabled`` without ``vm.resourceAdmission``: nobody waits for
    room, and the configuration of the creation is of the first version."""
    retry = await db.fetchrow(
        "SELECT * FROM vm_creation_retries WHERE job_id=$1", owner
    )
    configuration = json.loads(retry["controller_configuration"])
    configuration["version"] = 1
    configuration.pop("resource_admission", None)
    digest = canonical_configuration_digest(configuration)
    await _by_hand(db, "DELETE FROM vm_resource_waiters WHERE job_id=$1", owner)
    await _by_hand(db, "DELETE FROM vm_resource_admission_policy")
    await _by_hand(
        db,
        "UPDATE vm_creation_retries SET controller_configuration=$2::jsonb,"
        "controller_configuration_digest=$3 WHERE job_id=$1",
        owner,
        json.dumps(configuration),
        digest,
    )
    context = json.loads(
        await db.fetchval("SELECT context FROM jobs WHERE id=$1", owner)
    )
    context["vm"]["creation_request"].update(
        controller_configuration=configuration, controller_configuration_digest=digest
    )
    await _by_hand(
        db,
        "UPDATE jobs SET context=$2::jsonb WHERE id=$1",
        owner,
        json.dumps(context),
    )


UNSENT = pytest.mark.parametrize("status", ["created", "paused", "cancelled"])


async def _is_now(db, owner, status):
    if status == "cancelled":
        assert (await db.cancel_stateless_job(str(owner)))[0]
    else:
        await _set_status(db, owner, status)


@pytest.mark.asyncio
@SWITCH
@UNSENT
async def test_without_room_admission_a_first_vm_cannot_be_given_up(
    db, monkeypatch, status, switch
):
    """PostgreSQL knows "it was never asked for" only from a VM that waited for room.
    A click would cancel the Job, and no later one would end it. Its VM would be
    recorded without a charge, and that has no proof either: no way out."""
    monkeypatch.setenv("VM_JOB_CANCEL_RETENTION_ENABLED", switch)
    owner, person, _maintenance = await _waits_for_its_first_vm(
        db, monkeypatch, "stateless"
    )
    await _was_asked_without_room_admission(db, owner)
    monkeypatch.delenv("VM_RESOURCE_ADMISSION_CONFIG")
    await _is_now(db, owner, status)

    await person.is_refused(VM_NEEDS_AN_UPDATE)


@pytest.mark.asyncio
@UNSENT
async def test_room_admission_that_was_turned_off_gives_no_first_vm_up(
    db, monkeypatch, status
):
    """The pass over the waiting creations stands still. It goes on when room
    admission is on again."""
    owner, person, maintenance = await _waits_for_its_first_vm(
        db, monkeypatch, "stateless"
    )
    await _is_now(db, owner, status)
    ended = status == "cancelled"
    told = VM_NEEDS_AN_UPDATE if ended else VM_NOT_MADE_LET_IT_END
    with monkeypatch.context() as off:
        off.delenv("VM_RESOURCE_ADMISSION_CONFIG")
        await person.is_refused(told)
    await _by_hand(db, "UPDATE vm_resource_admission_policy SET mode='off'")
    await person.is_refused(told)
    await _by_hand(db, "UPDATE vm_resource_admission_policy SET mode='enforce'")

    assert await person.click() == IS_GIVEN_UP
    assert (await maintenance())["action"] == "cancelled"
    assert await person.click() == "deleted"


async def _is_claimed(db, request_id):
    [claim] = await VMCreationRetryStore(db).claim_due(limit=1)
    assert str(claim["request_id"]) == request_id
    return claim


async def _is_admitted_at_the_controller(db, owner, claim):
    allowed = await VMCreationRetryStore(db).authorize_controller(
        request_id=str(claim["request_id"]),
        claim_token=str(claim["claim_token"]),
        observed={
            "job_id": str(owner),
            "provision_generation": str(claim["provision_generation"]),
            "request_digest": claim["request_digest"],
            "controller_configuration_digest": claim["controller_configuration_digest"],
            "expected_pvc_uid": None,
        },
    )
    assert allowed["allowed"]
    assert await db.fetchval(
        "SELECT count(*) FROM vm_workspace_cleanup_admissions WHERE owner_id=$1 "
        "AND source='controller_vm_create' AND completed_at IS NULL",
        owner,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("lane", ["pinned", "stateless"])
@pytest.mark.parametrize("status", ["created", "paused"])
async def test_a_first_vm_that_has_its_room_is_waited_for(
    db, monkeypatch, status, lane
):
    """It is made next, and its room would stay in the way of the proof."""
    owner, person, maintenance = await _waits_for_its_first_vm(db, monkeypatch, lane)
    request_id = await maintenance.admits()
    await _set_status(db, owner, status)

    await person.is_refused(IN_USE)

    await _is_admitted_at_the_controller(db, owner, await _is_claimed(db, request_id))

    await person.is_refused(IN_USE)


@pytest.mark.asyncio
@pytest.mark.parametrize("lane", ["pinned", "stateless"])
@pytest.mark.parametrize("admitted", [False, True])
async def test_a_first_vm_whose_creation_has_stopped_is_not_waited_for(
    db, monkeypatch, admitted, lane
):
    """No pass goes on with it, so "in a minute" would be said for good. A Resume
    does."""
    owner, person, _maintenance = await _its_creation_has_stopped(
        db, monkeypatch, lane, admitted=admitted
    )

    await person.is_refused(CREATION_STOPPED)

    assert await resume_pending_creation(db, job_id=str(owner))
    assert await person.click() == IN_USE


@pytest.mark.asyncio
@pytest.mark.parametrize("admitted", [False, True])
@pytest.mark.parametrize("why", ["the_reason", "it_was_cancelled", "no_retries"])
async def test_a_stopped_creation_names_no_resume_that_leads_nowhere(
    db, monkeypatch, why, admitted
):
    owner, person, _maintenance = await _its_creation_has_stopped(
        db, monkeypatch, "stateless", admitted=admitted
    )
    if why == "the_reason":
        await _by_hand(
            db,
            "UPDATE vm_creation_retries SET reason='vm_identity_conflict' "
            "WHERE job_id=$1",
            owner,
        )
    elif why == "it_was_cancelled":
        await _set_status(db, owner, "cancelled")
    else:
        monkeypatch.setenv("VM_CREATION_RETRY_ENABLED", "false")

    # The passes go on with one that they have to take back.
    goes_on = admitted and why == "it_was_cancelled"
    await person.is_refused(IN_USE if goes_on else VM_NEEDS_AN_UPDATE)


@pytest.mark.asyncio
@pytest.mark.parametrize("lane", ["pinned", "stateless", "child"])
@pytest.mark.parametrize("status", ["paused", "failed"])
async def test_a_stopped_creation_says_when_a_cancel_would_be_the_end(
    db, monkeypatch, lane, status
):
    """Only the shared pool needs the switch for the VM of a cancelled Job, and not
    for a child Job."""
    owner, person, _maintenance = await _its_creation_has_stopped(
        db, monkeypatch, "pinned" if lane == "pinned" else "stateless", admitted=False
    )
    if lane == "child":
        await _is_a_child(db, owner)
    monkeypatch.setenv("VM_JOB_CANCEL_RETENTION_ENABLED", "false")
    await _set_status(db, owner, status)

    let_it_end = lane == "stateless"
    await person.is_refused(
        CREATION_STOPPED_LET_IT_END if let_it_end else CREATION_STOPPED
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("switch", ["true", "false"])
async def test_a_stopped_creation_of_a_child_can_be_told_to_cancel(
    charged_db, monkeypatch, switch
):
    """No switch decides about a child Job: it goes after a Cancel."""
    db = charged_db
    monkeypatch.setenv("VM_JOB_CANCEL_RETENTION_ENABLED", switch)
    owner, controller, reconciler = await _runs(db, monkeypatch, "paused")
    await _on(db, owner, "stateless")
    await _is_a_child(db, owner)
    assert (await db.cancel_stateless_job(str(owner)))[0]
    await _background(db, controller, owner, reconciler)

    person = Person(db, controller, owner, talked=1)
    assert await person.click() == "deleted"
    assert not controller.vm_present and not controller.disk_present


async def _is_a_child(db, owner):
    parent = await db.fetchval(
        "INSERT INTO jobs(description,status) VALUES('p','processing') RETURNING id"
    )
    await _by_hand(db, "UPDATE jobs SET parent_job_id=$2 WHERE id=$1", owner, parent)


async def _its_creation_has_stopped(db, monkeypatch, lane, *, admitted):
    monkeypatch.setenv("VM_CREATION_RETRY_ENABLED", "true")
    monkeypatch.setenv("VM_JOB_CANCEL_RETENTION_ENABLED", "true")
    owner, person, maintenance = await _waits_for_its_first_vm(db, monkeypatch, lane)
    request_id = await maintenance.admits()
    claim = await _is_claimed(db, request_id)
    if admitted:
        await _is_admitted_at_the_controller(db, owner, claim)
    store = VMCreationRetryStore(db)
    assert await store.apply_observation(
        request_id=request_id,
        claim_token=str(claim["claim_token"]),
        expected_revision=await db.fetchval(
            "SELECT revision FROM vm_creation_retries WHERE job_id=$1", owner
        ),
        observation={"outcome": "blocked"},
    )
    await _set_status(db, owner, "paused")
    assert await store.claim_due(limit=5) == []
    return owner, person, maintenance


@pytest.mark.asyncio
async def test_a_first_vm_whose_room_came_before_the_cancel_needs_an_update(
    db, monkeypatch
):
    """The Cancel gives the room back, and the record of it stays."""
    owner, person, maintenance = await _waits_for_its_first_vm(
        db, monkeypatch, "stateless"
    )
    await maintenance.admits()
    await _is_now(db, owner, "cancelled")

    await person.is_refused(VM_NEEDS_AN_UPDATE)


@pytest.mark.asyncio
@pytest.mark.parametrize("had", ["a_vm", "a_container", "a_worker"])
async def test_a_job_that_has_run_cannot_give_its_next_vm_up_like_a_first_one(
    db, monkeypatch, had
):
    """A Resume asked for another VM, or somebody moved the Job to one."""
    owner, person, _maintenance = await _waits_for_its_first_vm(
        db, monkeypatch, "stateless"
    )
    if had == "a_vm":
        await _by_hand(
            db, "UPDATE vm_creation_retries SET origin='resume' WHERE job_id=$1", owner
        )
    elif had == "a_container":
        await _marks(db, owner, "workspace_container", {"status": "deleted"})
    else:
        await _by_hand(
            db,
            "INSERT INTO worker_batch_attempts(job_id,lease_token,claimed_attempt,"
            "bundle_authorized_at,authority_digest) VALUES($1,7,1,now(),'sha256:it')",
            owner,
        )
    await _set_status(db, owner, "paused")

    await person.is_refused(VM_NOT_MADE_LET_IT_END)


#: What is left of a repository, a container or an IDE of the Job, or of another
#: workspace. ``$1`` is the Job.
LEFT_BEHIND = {
    "a_key_of_its_repository": (
        "INSERT INTO managed_repository_authorities(repository_owner,repo_name,"
        "authority_kind,authority_id,access_mode,clean_repo_url,public_key,"
        "public_key_fingerprint,private_key_ciphertext,status) VALUES('srw','it','job',"
        "$1,'write','https://git.example/srw/it','key','print','v1:it','revoking')"
    ),
    "a_start_of_a_container": (
        "INSERT INTO managed_repository_workspace_creation_reservations(owner_kind,"
        "owner_id,scope,claimed_by,desired_manifest_digest,expires_at) VALUES('job',$1,"
        "'workspace_container','it',repeat('0',64),now()+interval '1 minute')"
    ),
    "a_clean_up_of_a_container": (
        "INSERT INTO managed_repository_workspace_cleanup_intents(owner_kind,owner_id,"
        "scope,runtime_incarnation,target_disposition,pod_uid) SELECT 'job',$1,"
        "'workspace_container',pod,'deleted',pod FROM gen_random_uuid() pod"
    ),
    "the_end_of_an_ide": (
        "INSERT INTO managed_repository_process_zero_receipts(owner_kind,owner_id,scope,"
        "provisioner,runtime_incarnation) "
        "VALUES('job',$1,'ide','k8s',gen_random_uuid()::text)"
    ),
    "a_workspace_of_its_own": (
        "INSERT INTO srw_execution_workspace_bindings(execution_id,instance_id) "
        "SELECT execution_id,gen_random_uuid() FROM vm_creation_retries WHERE job_id=$1"
    ),
}


async def _its_repository_was_asked_for(db, owner, status):
    """``jobs.repo_name`` is written only when the repository is there."""
    intent = await db.reserve_managed_repository_creation_intent(
        repository_owner="srw",
        repo_name=f"job-{str(owner)[:8]}",
        authority_kind="job",
        authority_id=str(owner),
        project_id=None,
        access_mode="write",
    )
    if status == "conflicted":
        await db.conflict_managed_repository_creation_intent(str(intent["id"]))
    else:
        await db.fail_managed_repository_creation_intent(
            str(intent["id"]), failure_class="forge_create_or_adopt"
        )
    if status == "deleted":
        await _by_hand(
            db,
            "UPDATE managed_repository_creation_intents "
            "SET status='deleted',deleted_at=now() WHERE id=$1",
            intent["id"],
        )


async def _its_disk_is_prepared(db, owner):
    """``vm.preparation`` is on. The request for the VM says so everywhere."""
    disk = {"version": 1, "image": f"registry.example/it@sha256:{'a' * 64}"}
    retry = await db.fetchrow(
        "SELECT * FROM vm_creation_retries WHERE job_id=$1", owner
    )
    request = {**json.loads(retry["canonical_request"]), "preparation": disk}
    digest = canonical_request_digest(request)
    context = json.loads(
        await db.fetchval("SELECT context FROM jobs WHERE id=$1", owner)
    )
    vm = context["vm"]
    vm["preparation_request"] = disk
    vm["creation_request"].update(request=request, request_digest=digest)
    first = {**vm["creation_preflight"]["request"], "preparation": disk}
    vm["creation_preflight"].update(
        request=first, request_digest=canonical_request_digest(first)
    )
    await _by_hand(
        db,
        "UPDATE vm_creation_retries SET canonical_request=$2::jsonb,"
        "request_digest=$3 WHERE job_id=$1",
        owner,
        json.dumps(request),
        digest,
    )
    await _by_hand(
        db,
        "UPDATE vm_resource_waiters SET request_digest=$2 WHERE job_id=$1",
        owner,
        digest,
    )
    await _by_hand(
        db,
        "UPDATE jobs SET context=$2::jsonb WHERE id=$1",
        owner,
        json.dumps(context),
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "why",
    [
        "a_parent",
        "prepared",
        "pending",
        "conflicted",
        "a_repository_of_somebody",
        *LEFT_BEHIND,
    ],
)
async def test_a_first_vm_whose_job_is_no_plain_one_cannot_be_given_up(
    db, monkeypatch, why
):
    """The rest of what ``job_vm_never_issued_repository_safe`` wants, and a disk
    that somebody prepares. No Cancel changes it, so the click must not cancel the
    Job."""
    monkeypatch.setenv("VM_JOB_CANCEL_RETENTION_ENABLED", "true")
    owner, person, maintenance = await _waits_for_its_first_vm(
        db, monkeypatch, "stateless"
    )
    if why == "a_parent":
        parent = await db.fetchval(
            "INSERT INTO jobs(description,status) VALUES('p','processing') RETURNING id"
        )
        await _by_hand(
            db, "UPDATE jobs SET parent_job_id=$2 WHERE id=$1", owner, parent
        )
    elif why == "prepared":
        await _its_disk_is_prepared(db, owner)
    elif why in ("pending", "conflicted"):
        await _its_repository_was_asked_for(db, owner, why)
    elif why == "a_repository_of_somebody":
        await _marks(db, owner, "git_remote_url", "https://git.example/they/it")
    else:
        await _by_hand(db, LEFT_BEHIND[why], owner)
    await _set_status(db, owner, "paused")

    await person.is_refused(VM_NOT_MADE)

    # It still gets its VM when there is room.
    assert (await maintenance())["reason"] == "authority_current"


@pytest.mark.asyncio
async def test_a_first_vm_is_given_up_when_the_repository_of_its_job_is_gone(
    db, monkeypatch
):
    owner, person, maintenance = await _waits_for_its_first_vm(
        db, monkeypatch, "stateless"
    )
    await _its_repository_was_asked_for(db, owner, "deleted")
    await _set_status(db, owner, "paused")

    assert await person.click() == IS_GIVEN_UP
    assert (await maintenance())["action"] == "cancelled"
    assert await person.click() == "deleted"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "lane,status,prepared",
    [
        ("pinned", "created", False),
        ("pinned", "failed", False),
        ("pinned", "cancelled", False),
        ("stateless", "failed", False),
        ("pinned", "created", True),
        ("pinned", "failed", True),
        ("stateless", "failed", True),
        ("stateless", "cancelled", True),
    ],
)
async def test_a_job_whose_first_vm_cannot_be_given_up_stays_as_it_is(
    db, monkeypatch, status, lane, prepared
):
    """PostgreSQL takes "it was never asked for" only from a cancelled Job of the
    shared pool. The clean-up that the Delete began would keep the VM from coming."""
    owner, person, maintenance = await _waits_for_its_first_vm(db, monkeypatch, lane)
    if prepared:
        await _its_disk_is_prepared(db, owner)
    if (lane, status) == ("stateless", "cancelled"):
        await _is_now(db, owner, status)
    elif status != "created":
        await _set_status(db, owner, status)

    waits = status == "created"
    await person.is_refused(VM_NOT_MADE if waits else VM_NEEDS_AN_UPDATE)

    if status == "created":
        # It still gets its VM when there is room.
        assert await maintenance() == {
            "action": "unchanged",
            "reason": "authority_current",
        }


# --- nobody to ask about the VM ----------------------------------------------


@pytest.mark.asyncio
@LANES
@pytest.mark.parametrize("status", ["paused", "failed"])
async def test_without_a_vm_controller_nobody_is_said_to_work(
    charged_db, monkeypatch, status, lane
):
    db = charged_db
    if status == "failed":
        owner, controller, _, person = await _an_ended_job(
            db, monkeypatch, status, lane
        )
    else:
        owner, controller, _ = await _runs(db, monkeypatch, status)
        await _on(db, owner, lane)
        person = Person(db, controller, owner)
    monkeypatch.setattr(type(controller), "lifecycle_available", False)

    # A waiting Job of the shared pool is refused before that, for good.
    waits = (status, lane) == ("paused", "stateless")
    await person.is_refused(VM_NEEDS_AN_UPDATE if waits else VM_NOT_CHECKED)


# --- a disk that the reaper kept ---------------------------------------------


@pytest.mark.asyncio
@LANES
async def test_a_job_that_was_resumed_on_its_kept_disk_and_slept_loses_nothing(
    charged_db, monkeypatch, lane
):
    """The proofs of a retained Resume come with its own purge, so they are not asked
    for. But PostgreSQL refuses that purge as well when the reaper kept the disk."""
    db = charged_db
    owner, controller = await _asleep(db, monkeypatch, "waiting_for_reply")
    async with db.acquire() as conn, conn.transaction():
        await conn.execute("SET LOCAL session_replication_role=replica")
        await conn.execute(
            "UPDATE jobs SET execution_lane=$2,context=jsonb_set(context,"
            "'{_vm_job_retained_resume}',to_jsonb($3::text)) WHERE id=$1",
            owner,
            lane,
            str(uuid4()),
        )

    await Person(db, controller, owner).is_refused(NEEDS_AN_UPDATE)


# --- who was never asked -----------------------------------------------------


@pytest.mark.asyncio
@LANES
@pytest.mark.parametrize("status", ["completed", "failed", "cancelled"])
@pytest.mark.parametrize("workspace", ["none", "container", "borrowed"])
async def test_a_job_without_a_vm_of_its_own_goes_at_once(
    db, monkeypatch, status, workspace, lane
):
    """Nothing of all this holds a Job that has no VM to lose."""
    parent, context, runtime = None, {}, str(uuid4())
    if workspace == "container":
        context = {
            "workspace_container": {
                "status": "deleted",
                "provisioner": "k8s",
                "pod_name": "workspace-of-the-job",
                "_runtime_incarnation": runtime,
            }
        }
    async with db.acquire() as conn, conn.transaction():
        await conn.execute("SET LOCAL session_replication_role=replica")
        if workspace == "borrowed":
            vm = {
                "status": "ready",
                "provision_generation": str(uuid4()),
                "vm_uid": str(uuid4()),
            }
            parent = await conn.fetchval(
                "INSERT INTO jobs(description,status,context) "
                "VALUES('parent','completed',$1::jsonb) RETURNING id",
                json.dumps({"vm": vm}),
            )
            context = {"inherits_parent_workspace": True, "vm": vm}
        owner = await conn.fetchval(
            "INSERT INTO jobs(description,status,execution_lane,context,parent_job_id) "
            "VALUES('job',$1,$2,$3::jsonb,$4) RETURNING id",
            status,
            lane,
            json.dumps(context),
            parent,
        )
        if workspace == "container":
            # Its Pod and its volume claim are gone, and that is written down.
            await conn.execute(
                "INSERT INTO managed_repository_workspace_cleanup_intents(owner_kind,"
                "owner_id,scope,runtime_incarnation,intent_source,target_disposition,"
                "resource_policy,reclaim_shared_resources,lifecycle_fingerprint,"
                "pod_uid,capture_complete,resources_captured_at,phase,"
                "cleanup_completed_at,settled_at,result_kind,"
                "projection_transaction_id) VALUES('job',$1,'workspace_container',"
                "$2::text::uuid,'current','deleted','terminal_reclaim',true,'{}',"
                "$2::text::uuid,true,now(),'settled',now(),now(),'settled',1)",
                owner,
                runtime,
            )
            await conn.execute(
                "INSERT INTO managed_repository_process_zero_receipts(owner_kind,"
                "owner_id,scope,provisioner,runtime_incarnation,observed_at) "
                "VALUES('job',$1,'workspace_container','k8s',$2,now())",
                owner,
                runtime,
            )
    works_on = None if workspace == "borrowed" else owner
    agent = await _agent(db, works_on=works_on)
    async with db.acquire() as conn, conn.transaction():
        await conn.execute("SET LOCAL session_replication_role=replica")
        await conn.execute(
            "UPDATE jobs SET assigned_agent_id=$2 WHERE id=$1", owner, agent
        )
    await _on(db, owner, lane)
    await _claim(db, owner, seconds=600)
    await _has_talked(db, owner)
    controller = SimpleNamespace(
        vm_present=False, disk_present=False, lifecycle_available=False
    )

    assert await Person(db, controller, owner).click() == "deleted"

    assert await db.get_job(str(owner)) is None
