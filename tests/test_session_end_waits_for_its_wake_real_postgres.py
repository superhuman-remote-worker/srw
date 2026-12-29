"""The End and the Delete of a Session that falls asleep or wakes just now.

While its next VM is asked for and not there yet, only the record of that one leads to
the kept disk. On real PostgreSQL with the real sleep, wake and End. The cluster is
faked.
"""
# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

import json
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from fastapi import HTTPException

from orchestrator import main
from orchestrator.application import controls
from orchestrator.services import session_vm_disk_delete, thread_retirement
from orchestrator.services.session_vm_disk_delete import wait_for_the_vm_of_a_wake
from orchestrator.services.session_vm_final_save import (
    HELD_END_KEY,
    VM_END_KEY,
    files_were_given_up,
    held_end,
)
from orchestrator.services.vm_creation_retry_store import VMCreationRetryStore
from orchestrator.services.vm_idle_lifecycle import (
    VMIdleLifecycleService,
    VMIdleLifecycleStore,
)
from orchestrator.services.vm_thread_network import document
from tests import test_vm_session_end_after_idle_wake_real_postgres as wakes
from tests.test_session_end_saves_its_vm_real_postgres import Ending
from tests.test_vm_idle_session_delete_evidence_real_postgres import (
    Cluster,
    _base_db,  # noqa: F401
    _schema_applied,  # noqa: F401
    asleep_session,
    click,
    db,  # noqa: F401
    falling_asleep,
    hold_the_sleep,
    pg_dsn,  # noqa: F401
    setup,  # noqa: F401
    thread_schema,  # noqa: F401
)


async def opened_session(db, setup, monkeypatch):
    """It slept. Somebody opened it, and nobody has asked for its VM yet."""
    thread, operation, original = await asleep_session(db, setup, monkeypatch)
    wakes.stop_compute_keep_disk(setup)
    waking = await VMIdleLifecycleStore(db).request_thread_wake(
        str(thread["id"]), execution_requested=False
    )
    assert waking["id"] == operation["id"]
    return thread, waking, original


async def its_vm_is_asked_for(db, setup, monkeypatch, thread, waking, original):
    """The creation of its VM is recorded and waits."""
    owner = await db.get_thread(str(thread["id"]))
    request = json.loads(original["canonical_request"])
    assert await wakes.controller_provisioner(db, setup, monkeypatch).create_thread_vm(
        str(thread["id"]),
        vm_image=request["vm_image"],
        cpu_cores=request["cpu_cores"],
        memory=request["memory"],
        wake_operation_id=str(waking["id"]),
        expected_runtime_generation=str(owner["runtime_generation"]),
        expected_agent_id=None,
        expected_attach_token=None,
        expected_vm_context=document(owner["metadata"])["vm"],
    )
    source = await db.fetchrow(
        "SELECT * FROM vm_creation_retries WHERE thread_wake_operation_id=$1",
        waking["id"],
    )
    vm = document((await db.get_thread(str(thread["id"])))["metadata"])["vm"]
    assert vm["provision_generation"] == str(source["provision_generation"])
    # Nothing but this creation names the disk now.
    assert vm.get("vm_uid") is None and vm.get("rootdisk_pvc_uid") is None
    assert source["expected_pvc_uid"] == waking["pvc_uid"]
    return source


async def waking_session(db, setup, monkeypatch):
    opened = await opened_session(db, setup, monkeypatch)
    source = await its_vm_is_asked_for(db, setup, monkeypatch, *opened)
    return *opened[:2], source


def retirement_operations():
    return controls.thread_retirement_operations(main.app.state.resources)


async def everything(db, thread):
    return [
        [dict(row) for row in await db.fetch(query, thread["id"])]
        for query in (
            "SELECT * FROM threads WHERE id=$1",
            "SELECT * FROM vm_idle_operations WHERE owner_id=$1 ORDER BY id",
            "SELECT * FROM vm_creation_retries WHERE thread_id=$1 ORDER BY request_id",
        )
    ]


async def _begin_an_end(db, thread, monkeypatch, *, authorize=True):
    """Begin asks for the VM of a wake now. This one is of a version that did not."""
    with monkeypatch.context() as older:
        older.setattr(
            session_vm_disk_delete,
            "WAKE_WITHOUT_ITS_VM_SQL",
            "SELECT 1 WHERE $1::uuid IS NULL",
            raising=False,
        )
        begun = await db.begin_pinned_thread_retirement(
            str(thread["id"]), permanent=False
        )
    if authorize:
        assert await db.authorize_pinned_thread_retirement(
            str(thread["id"]),
            token=begun["token"],
            generation=begun["generation"],
            settle_status="ended",
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("delete", [False, True], ids=["end", "delete"])
async def test_a_click_waits_until_the_vm_is_there(db, setup, monkeypatch, delete):
    done, again = ("deleted", "Delete") if delete else ("ended", "End")
    thread, waking, source = await waking_session(db, setup, monkeypatch)
    Cluster(db, monkeypatch, await db.get_thread(str(thread["id"])))
    before = await everything(db, thread)

    for _ in range(2):
        with pytest.raises(HTTPException) as refused:
            await click(db, thread, delete=delete)
        assert refused.value.status_code == 409
        detail = refused.value.detail
        assert detail["code"] == "session_vm_is_starting"
        assert detail["message"].startswith(f"The session was not {done}: ")
        assert f"its VM has to run before it can be {done}" in detail["message"]
        assert f"{again} the session again" in detail["message"]
    assert await everything(db, thread) == before

    # Its VM gets room. The wake was not harmed, and now the click goes through.
    made = await wakes.actuate(db, setup, source["request_id"])
    vm = await wakes.publish_ready(db, thread["id"], made)
    await VMIdleLifecycleStore(db).mark_thread_wake_ready(
        str(waking["id"]),
        generation=vm["provision_generation"],
        vm_uid=vm["vm_uid"],
        vmi_uid=vm["vmi_uid"],
        launcher_uid=vm["active_pod_uid"],
        pvc_uid=vm["rootdisk_pvc_uid"],
    )
    cluster = Cluster(db, monkeypatch, await db.get_thread(str(thread["id"])))
    assert await click(db, thread, delete=delete) == done
    assert cluster.disk is not delete and cluster.asked == [delete]
    if delete:
        return
    left = document((await db.get_thread(str(thread["id"])))["metadata"])["vm"]
    assert left["rootdisk_pvc_uid"] == str(waking["pvc_uid"])


async def a_pass_looks(db, waking):
    """What the reconciler does with a wake whose VM is not there yet."""
    service = VMIdleLifecycleService(db, None, None)
    operation = await service.store.claim(str(waking["id"]), claimant=service.claimant)
    await service._wait_for_thread_vm(
        operation, await service.store.wake_progress(operation)
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("delete", [False, True], ids=["end", "delete"])
@pytest.mark.parametrize(
    "stopped_for,reason,starts_again",
    [
        ("vm_creation_retry_blocked", "restore_failed", True),
        ("disk_unusable", "disk_unusable", True),
        ("creation_evidence_unproven", "restore_failed", False),
        ("retained_disk_changed", "disk_missing", False),
        ("volume_missing", "volume_missing", False),
        ("volume_replaced", "volume_replaced", False),
    ],
)
async def test_a_click_on_a_wake_that_is_held_says_what_helps(
    db, setup, monkeypatch, stopped_for, reason, starts_again, delete
):
    """No VM comes by itself then, so "when its VM is running" would be a dead end.
    Opening the Session is one too where nobody asks for the VM again."""
    thread, waking, source = await waking_session(db, setup, monkeypatch)
    Cluster(db, monkeypatch, await db.get_thread(str(thread["id"])))
    await db.execute(
        "UPDATE vm_creation_retries SET state='reconciling',claim_token=$2,"
        "claim_expires_at=clock_timestamp()+interval '1 minute' WHERE request_id=$1",
        source["request_id"],
        uuid4(),
    )
    await db.execute(
        "UPDATE vm_creation_retries SET state='attention',reason=$2,claim_token=NULL,"
        "claim_expires_at=NULL WHERE request_id=$1",
        source["request_id"],
        stopped_for,
    )
    await a_pass_looks(db, waking)
    before = await everything(db, thread)
    (held,) = before[1]
    assert (held["phase"], held["reason"]) == ("wake_held", reason)

    with pytest.raises(HTTPException) as refused:
        await click(db, thread, delete=delete)

    assert refused.value.status_code == 409
    detail = refused.value.detail
    assert detail["code"] == (
        "session_vm_did_not_start" if starts_again else "session_vm_start_needs_help"
    )
    assert "its VM did not start" in detail["message"]
    assert ("Open the session" in detail["message"]) is starts_again
    assert "administrator has to look at it" in detail["message"]
    assert await everything(db, thread) == before

    # What the text says is what a person gets who opens it now.
    assert await VMIdleLifecycleStore(db).request_thread_wake(
        str(thread["id"]), execution_requested=True
    )
    await a_pass_looks(db, waking)
    asked = await db.fetchval(
        "SELECT state FROM vm_creation_retries WHERE request_id=$1",
        source["request_id"],
    )
    assert (asked == "queued") is starts_again


@pytest.mark.asyncio
@pytest.mark.parametrize("delete", [False, True], ids=["end", "delete"])
async def test_a_wake_that_is_held_for_a_passing_fault_is_waking_up(
    db, setup, monkeypatch, delete
):
    """A pass that failed holds it for a minute. Its creation still waits."""
    thread, waking, _source = await waking_session(db, setup, monkeypatch)
    Cluster(db, monkeypatch, await db.get_thread(str(thread["id"])))
    store = VMIdleLifecycleStore(db)
    operation = await store.claim(str(waking["id"]), claimant="a-pass")
    assert await store.hold(
        str(waking["id"]),
        token=operation["claim_token"],
        claimant="a-pass",
        reason="effect_unavailable",
    )
    before = await everything(db, thread)
    assert before[1][0]["phase"] == "wake_held"

    with pytest.raises(HTTPException) as refused:
        await click(db, thread, delete=delete)

    detail = refused.value.detail
    assert detail["code"] == "session_vm_is_starting"
    assert "it is waking up" in detail["message"]
    assert "administrator" not in detail["message"]
    assert await everything(db, thread) == before

    # And so it does, without anybody.
    await a_pass_looks(db, waking)
    assert (await everything(db, thread))[1][0]["phase"] == "waking"


@pytest.mark.asyncio
async def test_a_wake_that_writes_its_record_just_before_begin_is_waited_for_too(
    db, setup, monkeypatch
):
    """The End has asked, and found the record of the VM that slept."""
    opened = await opened_session(db, setup, monkeypatch)
    thread = opened[0]
    Cluster(db, monkeypatch, thread)
    begin, wrote = db.begin_pinned_thread_retirement, []

    async def after_the_wake(*args, **kwargs):
        if not wrote:
            await its_vm_is_asked_for(db, setup, monkeypatch, *opened)
            wrote.append(await everything(db, thread))
        return await begin(*args, **kwargs)

    monkeypatch.setattr(db, "begin_pinned_thread_retirement", after_the_wake)
    with pytest.raises(HTTPException) as refused:
        await click(db, thread)

    assert refused.value.status_code == 409
    assert refused.value.detail["code"] == "session_vm_is_starting"
    assert "it is waking up" in refused.value.detail["message"]
    # Nothing has begun, so the VM still comes.
    assert [await everything(db, thread)] == wrote


@pytest.mark.asyncio
async def test_an_end_that_has_begun_leaves_the_disk_a_name(db, setup, monkeypatch):
    """One of an older version, or one that began a moment before the wake."""
    thread, waking, source = await waking_session(db, setup, monkeypatch)
    await _begin_an_end(db, thread, monkeypatch)
    record = document((await db.get_thread(str(thread["id"])))["metadata"])["vm"]

    for _ in range(2):
        settled = await VMCreationRetryStore(db).settle_never_issued(
            request_id=str(source["request_id"])
        )
        assert settled == {"settled": False, "reason": "creation_keeps_a_disk"}

    now = await db.get_thread(str(thread["id"]))
    assert document(now["metadata"])["vm"] == record
    assert now["runtime_retirement_token"] is not None and now["status"] != "ended"
    assert await db.fetchval(
        "SELECT expected_pvc_uid=$2 AND state='cancel_requested' "
        "FROM vm_creation_retries WHERE request_id=$1",
        source["request_id"],
        waking["pvc_uid"],
    )


@pytest.mark.asyncio
async def test_a_wake_that_asked_for_no_vm_holds_no_end(db, setup, monkeypatch):
    """The record is still that of the VM that slept."""
    thread, _operation, _source = await asleep_session(db, setup, monkeypatch)
    await wait_for_the_vm_of_a_wake(str(thread["id"]), store=db)
    assert await VMIdleLifecycleStore(db).request_thread_wake(
        str(thread["id"]), execution_requested=True
    )

    await wait_for_the_vm_of_a_wake(str(thread["id"]), store=db)


@pytest.mark.asyncio
async def test_a_delete_ends_a_vm_first_that_is_not_ready(db, setup, monkeypatch):
    """A Delete that wrote itself down would have kept that VM from getting ready."""
    thread, waking, source = await waking_session(db, setup, monkeypatch)
    await wakes.actuate(db, setup, source["request_id"])
    cluster = Cluster(db, monkeypatch, await db.get_thread(str(thread["id"])))
    assert cluster.vm["vm_uid"] and cluster.vm["status"] != "ready"
    assert cluster.vm["rootdisk_pvc_uid"] == str(waking["pvc_uid"])

    assert await click(db, thread, delete=True) == "deleted"

    assert cluster.asked == [False, True] and not cluster.disk
    assert await db.get_thread(str(thread["id"])) is None


@pytest.mark.asyncio
async def test_one_delete_is_enough_when_that_end_is_held_at_the_vm(
    db, setup, monkeypatch
):
    """The disk goes with a VM that nobody has reached. An End waits for its files,
    and a Delete needs none of them. The detector finishes both."""
    thread, _waking, source = await waking_session(db, setup, monkeypatch)
    await wakes.actuate(db, setup, source["request_id"])
    cluster = Cluster(db, monkeypatch, await db.get_thread(str(thread["id"])))
    monkeypatch.setattr(cluster, "vm_takes_its_disk", AsyncMock(return_value=True))
    monkeypatch.setattr(
        cluster, "vm_never_ran", AsyncMock(return_value=False), raising=False
    )
    end = retirement_operations().end_thread_flow
    current = await db.get_thread(str(thread["id"]))

    told = await end(str(thread["id"]), current, permanent=True, force=False)

    assert told["status"] == "ending" and told["retirement_permanent"] is True
    held = await db.get_thread(str(thread["id"]))
    token = held_end(held)
    assert token and files_were_given_up(held, token) and cluster.asked == []

    assert await click(db, thread, delete=True) == "deleted"
    assert cluster.asked == [False, True] and not cluster.disk
    assert await db.get_thread(str(thread["id"])) is None


@pytest.mark.asyncio
async def test_a_delete_over_an_end_that_gave_the_vm_up_writes_nothing(
    db, setup, monkeypatch
):
    """That VM does not come any more, and nobody can open the Session. It says that
    nothing was changed, so the files are not given up either."""
    thread, _waking, _source = await waking_session(db, setup, monkeypatch)
    await _begin_an_end(db, thread, monkeypatch)
    begun = await db.get_thread(str(thread["id"]))
    note = {HELD_END_KEY: {"retirement": str(begun["runtime_retirement_token"])}}
    await db.execute(
        "UPDATE threads SET metadata=jsonb_set(metadata,ARRAY[$2::text],$3::jsonb) "
        "WHERE id=$1",
        thread["id"],
        VM_END_KEY,
        json.dumps(note),
    )
    assert held_end(await db.get_thread(str(thread["id"])))
    Cluster(db, monkeypatch, begun)
    before = await everything(db, thread)

    with pytest.raises(HTTPException) as refused:
        await click(db, thread, delete=True)

    detail = refused.value.detail
    assert detail["code"] == "session_end_left_open"
    assert "it is already ending" in detail["message"]
    assert "administrator has to look at it" in detail["message"]
    # This Delete is not noted, and nobody can open the Session.
    assert detail["message"].endswith("Delete it again when it has ended.")
    assert "Open" not in detail["message"]
    assert await everything(db, thread) == before


async def detector_passes(db, monkeypatch, times):
    session = SimpleNamespace(db=db, monkeypatch=monkeypatch, time_passes=AsyncMock())
    await Ending.detector_passes(session, times)


@pytest.mark.asyncio
async def test_a_delete_during_an_end_is_noted_and_the_detector_finishes_both(
    db, setup, monkeypatch
):
    """Somebody is at that End just now. It has not come to its VM yet, so it has no
    note of its own that it is held there."""
    thread, _waking, source = await waking_session(db, setup, monkeypatch)
    await wakes.actuate(db, setup, source["request_id"])
    await _begin_an_end(db, thread, monkeypatch)
    cluster = Cluster(db, monkeypatch, await db.get_thread(str(thread["id"])))
    end = retirement_operations().end_thread_flow
    current = await db.get_thread(str(thread["id"]))

    async with db.try_thread_advisory_lock(str(thread["id"])) as owned:
        assert owned
        told = await end(str(thread["id"]), current, permanent=True, force=False)

    assert told == {
        "status": "ending",
        "retirement_disposition": "ended",
        "retirement_permanent": True,
    }
    now = await db.get_thread(str(thread["id"]))
    token = str(now["runtime_retirement_token"])
    assert held_end(now) is None and files_were_given_up(now, token)
    assert cluster.asked == []

    await detector_passes(db, monkeypatch, 4)
    assert cluster.asked == [False, True] and not cluster.disk
    assert await db.get_thread(str(thread["id"])) is None


@pytest.mark.asyncio
async def test_a_delete_is_not_noted_with_the_end_of_a_later_life(
    db, setup, monkeypatch
):
    """The End that it met was finished, somebody has resumed the Session, and now
    that one ends. Nobody has given its files up."""
    thread, _waking, source = await waking_session(db, setup, monkeypatch)
    await wakes.actuate(db, setup, source["request_id"])
    await _begin_an_end(db, thread, monkeypatch)
    cluster = Cluster(db, monkeypatch, await db.get_thread(str(thread["id"])))
    end = retirement_operations().end_thread_flow
    earlier = dict(await db.get_thread(str(thread["id"])))
    earlier["runtime_generation"] = uuid4()
    before = await everything(db, thread)

    async with db.try_thread_advisory_lock(str(thread["id"])) as owned:
        assert owned
        with pytest.raises(HTTPException) as refused:
            await end(str(thread["id"]), earlier, permanent=True, force=False)

    assert refused.value.status_code == 409
    assert "it was resumed in the meantime" in refused.value.detail["message"]
    assert await everything(db, thread) == before and cluster.asked == []


@pytest.mark.asyncio
@pytest.mark.parametrize("authorized", [True, False])
async def test_a_delete_finishes_an_end_that_was_left_in_its_sleep(
    db, setup, monkeypatch, authorized
):
    thread, _operation, _source = await asleep_session(db, setup, monkeypatch)
    await _begin_an_end(db, thread, monkeypatch, authorize=authorized)
    cluster = Cluster(db, monkeypatch, thread)

    assert await click(db, thread, delete=True) == "deleted"

    assert not cluster.disk and cluster.asked[-1] is True
    assert await db.get_thread(str(thread["id"])) is None


@pytest.mark.asyncio
async def test_a_resume_right_after_that_end_wins_over_the_delete(
    db, setup, monkeypatch
):
    """Whoever resumed it has a Session that nobody deleted."""
    thread, _operation, _source = await asleep_session(db, setup, monkeypatch)
    await _begin_an_end(db, thread, monkeypatch)
    cluster = Cluster(db, monkeypatch, thread)
    reserve = db.reserve_pinned_thread_idle_terminal_end

    async def resumed_first(thread_id):
        answer = await reserve(thread_id)
        if answer == "none":
            async with db.acquire() as conn, conn.transaction():
                await conn.execute("SET LOCAL session_replication_role=replica")
                await conn.execute(
                    "UPDATE threads SET runtime_generation=gen_random_uuid() "
                    "WHERE id=$1",
                    thread["id"],
                )
        return answer

    monkeypatch.setattr(db, "reserve_pinned_thread_idle_terminal_end", resumed_first)
    with pytest.raises(HTTPException) as refused:
        await click(db, thread, delete=True)

    assert refused.value.status_code == 409 and cluster.disk
    assert "it was resumed in the meantime" in refused.value.detail["message"]
    assert await db.get_thread(str(thread["id"])) is not None


@pytest.mark.asyncio
async def test_a_resume_between_that_end_and_the_delete_wins(db, setup, monkeypatch):
    """The End that went first is done, and the Delete has not looked at it yet."""
    thread, _waking, source = await waking_session(db, setup, monkeypatch)
    await wakes.actuate(db, setup, source["request_id"])
    cluster = Cluster(db, monkeypatch, await db.get_thread(str(thread["id"])))
    ends = thread_retirement._end_thread_flow_owned

    async def and_somebody_resumes(*args, permanent, **kwargs):
        answer = await ends(*args, permanent=permanent, **kwargs)
        if not permanent:
            assert answer == {"status": "ended"}
            assert await db.resume_thread(str(thread["id"]))
        return answer

    monkeypatch.setattr(
        thread_retirement, "_end_thread_flow_owned", and_somebody_resumes
    )
    with pytest.raises(HTTPException) as refused:
        await click(db, thread, delete=True)

    assert refused.value.status_code == 409 and cluster.disk
    assert "it was resumed in the meantime" in refused.value.detail["message"]
    after = await db.get_thread(str(thread["id"]))
    assert after["status"] != "ended" and after["runtime_retirement_token"] is None


@pytest.mark.asyncio
@pytest.mark.parametrize("held", [False, True], ids=["releasing", "release_held"])
@pytest.mark.parametrize("delete", [False, True], ids=["end", "delete"])
async def test_a_click_while_the_vm_stops_for_its_sleep_loses_nothing(
    db, setup, monkeypatch, held, delete
):
    """Its agent is gone, and it is not proven yet that its VM is."""
    async with falling_asleep(db, setup, monkeypatch, "complete_release") as (
        thread,
        go_on,
    ):
        if held:
            await hold_the_sleep(db, thread)
        cluster = Cluster(db, monkeypatch, thread)
        with pytest.raises(HTTPException) as refused:
            await click(db, thread, delete=delete)
        assert refused.value.status_code == (409 if delete else 503)
        assert cluster.asked == [] and cluster.disk

        # The sleep goes on under an End that has begun, and then that End is finished.
        await go_on()
        assert await click(db, thread, delete=delete) == (
            "deleted" if delete else "ended"
        )

    assert cluster.disk is not delete
    left = await db.get_thread(str(thread["id"]))
    if not delete:
        vm = document(left["metadata"])["vm"]
        assert vm["rootdisk"] == "kept"
        assert vm["rootdisk_pvc_uid"] == cluster.vm["rootdisk_pvc_uid"]
        assert await click(db, thread, delete=True) == "deleted" and not cluster.disk
