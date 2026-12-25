"""A permanent Delete of a Session does not take a disk that is not its own.

Somebody put a volume claim with files under the name of the Session's VM disk. No
creation of the Session made it, and no VM of the Session ran on it. The Delete is
refused before it changes anything, and names the claim. Once a VM of the Session
has run on the disk, it is the Session's own.

Here disks outlive their VMs (``persistentRootdisk`` on). The installation as the
chart makes it is in ``test_session_delete_default_installation_real_postgres``.

Real: PostgreSQL, the End flow that the route calls, the orchestrator and the
controller, signed answers included. Faked: the Kubernetes API.
"""
# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

import asyncio
import copy
import json
import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import httpx
import pytest
from fastapi import HTTPException

from orchestrator import main
from orchestrator.application import controls
from orchestrator.services import (
    account_retirement,
    session_vm_disk_delete,
    thread_retirement,
)
from orchestrator.services import vm_provisioner as vm_module
from orchestrator.services import vm_thread_legacy_absence as legacy
from orchestrator.services.cloud_mount_status import record_files_put_aside
from orchestrator.services.pinned_retirement import PinnedRetirementOperations
from tests.test_kept_disk_survives_failed_creation_real_postgres import (
    Session,
    _failed,
    _kept_by_the_reaper,
    db,  # noqa: F401
    no_wait,  # noqa: F401
)
from tests.test_vm_lifecycle_cleanup_real_postgres import (
    _schema_applied,  # noqa: F401
    controller_settings,  # noqa: F401
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    profiled_idle_image_policy,  # noqa: F401
)

DELETED = {"status": "deleted"}


class Home(Session):
    """The Session of a person, and what the page and the clean-ups can do with it."""

    @property
    def claim(self):
        return f"agent-vm-{self.owner}-rootdisk"

    async def flow(self, _thread_id=None, _thread=None, **options):
        """The body of End and Delete, as the route calls it."""
        resources = main.app.state.resources
        operations = controls.stale_agent_detector_dependencies(
            resources
        ).thread_retirement_operations()
        return await operations.end_thread_flow(
            self.owner,
            dict(await self.db.get_thread(self.owner)),
            **{"permanent": True, "force": True, **options},
        )

    async def refused(self, status, code, **options):
        """A Delete that is refused leaves everything as it was."""
        before = dict(await self.db.get_thread(self.owner))
        objects = copy.deepcopy(self.cluster.objects)
        clean_ups = await self.clean_ups(self.owner)
        with pytest.raises(HTTPException) as answer:
            await self.flow(**options)
        assert (answer.value.status_code, answer.value.detail["code"]) == (status, code)
        assert dict(await self.db.get_thread(self.owner)) == before
        assert self.cluster.objects == objects
        assert await self.clean_ups(self.owner) == clean_ups
        return answer.value.detail["message"]

    async def names_the_claim(self):
        """Twice, as a person clicks. An administrator finds the claim by it."""
        for _ in range(2):
            message = await self.refused(409, "vm_disk_unknown")
            assert self.claim in message and self.disk_uid in message

    async def its_vm_is_being_made(self, monkeypatch, start):
        """The VM exists, and SRW has not read the answer yet. Returns what reads it."""
        made, read = asyncio.Event(), asyncio.Event()

        async def late(request):
            answer = await self._controller_answers(request)
            if request.method == "POST" and not read.is_set():
                made.set()
                await read.wait()
            return answer

        client = self.provisioner._http_client
        monkeypatch.setattr(client, "_transport", httpx.MockTransport(late))
        starting = asyncio.create_task(start())
        await asyncio.wait_for(made.wait(), 30)

        async def is_read():
            read.set()
            await starting

        return is_read

    def after_the_first_question(self, monkeypatch, happens):
        """A person's Delete asks whose the disk is. Then this happens."""
        asks = thread_retirement.refuse_over_a_found_disk

        async def then(*args, **kwargs):
            answer = await asks(*args, **kwargs)
            await happens()
            return answer

        monkeypatch.setattr(thread_retirement, "refuse_over_a_found_disk", then)

    def before_begin(self, monkeypatch, happens):
        """All questions are asked. Then this happens, once."""
        begins, waiting = self.db.begin_pinned_thread_retirement, [happens]

        async def then(*args, **kwargs):
            if waiting:
                await waiting.pop()()
            return await begins(*args, **kwargs)

        monkeypatch.setattr(self.db, "begin_pinned_thread_retirement", then)

    async def has_not_begun(self):
        """No Delete holds this Session."""
        thread = await self.db.get_thread(self.owner)
        assert thread["runtime_retirement_token"] is None
        assert thread["status"] != "ending"

    async def writes(self, vm):
        await self.db.execute(
            "UPDATE threads SET metadata=jsonb_set(metadata,'{vm}',$2::jsonb) "
            "WHERE id=$1",
            UUID(self.owner),
            json.dumps(vm),
        )


async def _home(db, monkeypatch):
    """A Session whose VM is gone. Its own disk is there."""
    session, before = await _kept_by_the_reaper(db, monkeypatch)
    session.__class__ = Home
    resources = main.app.state.resources
    monkeypatch.setattr(resources, "postgres_db", db)
    monkeypatch.setattr(
        resources.session_router, "teardown_route", AsyncMock(return_value=True)
    )
    monkeypatch.setattr(vm_module, "vm_provisioner", session.provisioner)
    return session, before


async def _with_a_found_disk(db, monkeypatch, state, retry="false"):
    """Its own disk vanished, a start failed, and there are somebody's files now.
    The disk went when SRW had just seen it: without it no VM is asked for.

    ``failed``: nobody has looked since. ``at_rest``: the sweep has. ``ended``: a
    person has ended it. ``replaced``: no start was tried, so the record still names
    its own disk. ``started``: its next VM is there, on that disk, and has not run
    yet."""
    session, before = await _home(db, monkeypatch)
    if state == "replaced":
        session.the_disk_vanishes()
        session.cluster.make_disk(session.owner, str(uuid4()))
        monkeypatch.setenv("VM_CREATION_RETRY_ENABLED", retry)
        return session
    session.meanwhile = session.the_disk_vanishes
    session.repaired = session.breaks("vm")
    await session.opens()
    made = session.disk_uid
    assert made not in {None, before["rootdisk_pvc_uid"]}
    await _failed(session, made)
    session.cluster.put_claim_back(session.owner)
    if state != "failed":
        assert await session.prove(session.owner) == "proven"
    if state == "ended":
        await session.ends()
    if state == "started":
        session.repaired()
        session.runs(await session.opens(), session.disk_uid)
        session.cluster.machines_stop()
    monkeypatch.setenv("VM_CREATION_RETRY_ENABLED", retry)
    return session


STATES = ["failed", "at_rest", "ended", "started", "replaced"]


@pytest.mark.asyncio
@pytest.mark.parametrize("retry", ["false", "true"])
@pytest.mark.parametrize("state", STATES)
async def test_the_delete_is_refused_and_names_the_claim(
    db,
    monkeypatch,
    state,
    retry,
):
    session = await _with_a_found_disk(db, monkeypatch, state, retry)

    await session.names_the_claim()


@pytest.mark.asyncio
@pytest.mark.parametrize("state", STATES)
async def test_the_delete_goes_on_when_the_claim_is_gone(
    db,
    monkeypatch,
    state,
):
    session = await _with_a_found_disk(db, monkeypatch, state)
    await session.names_the_claim()
    if state == "started":
        # Kubernetes keeps a claim while a VM uses it.
        await session.flow(permanent=False)

    session.the_disk_vanishes()

    assert await session.flow() == DELETED
    assert await db.get_thread(session.owner) is None


@pytest.mark.asyncio
@pytest.mark.parametrize("state", STATES[:4])
async def test_an_end_goes_on_and_leaves_the_disk(
    db,
    monkeypatch,
    state,
):
    session = await _with_a_found_disk(db, monkeypatch, state)
    files = session.disk_uid

    assert (await session.flow(permanent=False))["status"] == "ended"

    assert session.disk_uid == files
    await session.names_the_claim()


@pytest.mark.asyncio
async def test_a_disk_on_which_its_vm_has_run_is_its_own(
    db,
    monkeypatch,
):
    session = await _with_a_found_disk(db, monkeypatch, "at_rest")
    files = session.disk_uid
    session.repaired()
    session.runs(await session.opens(), files)
    vm = await session.record()
    await session.writes(vm | {"ssh_verified_at": "2026-12-24T09:00:00+00:00"})
    session.cluster.machines_stop()

    await session.ends()
    assert session.disk_uid == files

    assert await session.flow() == DELETED
    assert session.disk_uid is None


@pytest.mark.asyncio
@pytest.mark.parametrize("state", STATES)
async def test_a_silent_controller_changes_nothing(
    db,
    monkeypatch,
    state,
):
    session = await _with_a_found_disk(db, monkeypatch, state)

    def silent(request):
        raise httpx.ConnectError("no controller", request=request)

    with monkeypatch.context() as once:
        client = session.provisioner._http_client
        once.setattr(client, "_transport", httpx.MockTransport(silent))
        for _ in range(2):
            message = await session.refused(503, "vm_check_failed")
            assert "again in a few minutes" in message

    await session.names_the_claim()


@pytest.mark.asyncio
@pytest.mark.parametrize("state", STATES)
async def test_the_deletion_of_an_account_leaves_the_disk_and_says_so_once(
    db,
    monkeypatch,
    caplog,
    state,
):
    """Nobody can answer a refusal there."""
    session = await _with_a_found_disk(db, monkeypatch, state)
    files = session.disk_uid
    owner = await db.fetchval(
        "SELECT user_id::text FROM threads WHERE id=$1", UUID(session.owner)
    )
    retired = {"user_id": owner}
    store = SimpleNamespace(
        get_thread=db.get_thread,
        retiring_user_active_jobs=AsyncMock(return_value=[]),
        retiring_user_thread_ids=db.retiring_user_thread_ids,
    )
    dependencies = SimpleNamespace(
        store=store,
        end_thread_flow=session.flow,
        cancel_job=None,
        log=logging.getLogger("tests.account_retirement"),
    )
    caplog.clear()

    await account_retirement._end_work(retired, dependencies)
    await account_retirement._delete_sessions(retired, dependencies)

    assert await db.get_thread(session.owner) is None
    assert session.disk_uid == files
    (warning,) = [
        record.getMessage()
        for record in caplog.records
        if record.levelno >= logging.WARNING
        and record.name.startswith("orchestrator.")
        and session.claim in record.getMessage()
    ]
    assert files in warning


@pytest.mark.asyncio
async def test_a_disk_that_comes_after_the_look_is_not_taken(
    db,
    monkeypatch,
):
    session, before = await _home(db, monkeypatch)
    session.meanwhile = session.the_disk_vanishes
    session.breaks("vm")
    await session.opens()
    made = session.disk_uid
    assert made not in {None, before["rootdisk_pvc_uid"]}
    await _failed(session, made)
    session.the_disk_vanishes()
    real = legacy.settle_legacy_failed_vm_absence

    async def after_the_look(*args, **kwargs):
        session.cluster.make_disk(session.owner, str(uuid4()))
        return await real(*args, **kwargs)

    monkeypatch.setattr(
        thread_retirement, "settle_legacy_failed_vm_absence", after_the_look
    )
    with pytest.raises(HTTPException) as answer:
        await session.flow()

    assert answer.value.detail["code"] == "vm_disk_unknown"
    assert session.disk_uid is not None
    assert (await db.get_thread(session.owner))["runtime_retirement_token"] is None


@pytest.mark.asyncio
@pytest.mark.parametrize("made_by", ["nobody", "the_vm_before", "an_older_controller"])
async def test_what_an_older_version_left(
    db,
    monkeypatch,
    made_by,
):
    """v0.6.1 wrote only that a creation had failed. The disk says who made it."""
    session, before = await _home(db, monkeypatch)
    session.breaks("never_sent")
    await session.opens()
    vm = await _failed(session, before["rootdisk_pvc_uid"])
    for key in ("replaced_vm", "previous_rootdisk", "rootdisk"):
        vm.pop(key, None)
    await session.writes(vm)
    if made_by == "an_older_controller":
        # It marked no disk. The clean-up of the VM before names this one.
        volume = session.cluster.objects["datavolumes", session.claim]
        volume["metadata"]["annotations"] = {}
    else:
        session.the_disk_vanishes()
        generation = {
            "nobody": str(uuid4()),
            "the_vm_before": before["provision_generation"],
        }[made_by]
        session.cluster.make_disk(session.owner, generation)

    if made_by == "nobody":
        await session.names_the_claim()
        return
    session.refuses = None
    assert await session.flow() == DELETED
    assert session.disk_uid is None


@pytest.mark.asyncio
@pytest.mark.parametrize("how", [None, "vm", "never_sent"])
async def test_its_own_disk_goes_with_it(db, monkeypatch, how):
    """The ordinary case, and the one after a start that failed."""
    session, _before = await _home(db, monkeypatch)
    if how is not None:
        repaired = session.breaks(how)
        await session.opens()
        repaired()

    assert await session.flow() == DELETED

    assert session.disk_uid is None
    assert await db.get_thread(session.owner) is None


@pytest.mark.asyncio
@pytest.mark.parametrize("ended", (False, True))
async def test_a_delete_asks_for_files_that_a_message_put_aside(db, monkeypatch, ended):
    """They are on that disk, and nowhere else."""
    session, _before = await _home(db, monkeypatch)
    place = "~/unsent-cloud-files/old-20261225T010000Z"
    entry = {"folder": "old", "count": 1, "files": ["draft.odt"], "kept_in": place}
    assert await record_files_put_aside(db, session.owner, {"folders": [entry]})
    # An End takes nothing along, so it does not ask. It says where they are.
    ended_with = {"status": "ended", "lost_uploads": [entry]}
    if ended:
        assert await session.flow(permanent=False, force=False) == ended_with

    for _ in range(2):
        message = await session.refused(409, "cloud_uploads_pending", force=False)
        assert place in message and "again in a moment" not in message
    assert session.disk_uid is not None

    if not ended:
        assert await session.flow(permanent=False, force=False) == ended_with
    # Not yet: the Delete waits for an idle release.
    with monkeypatch.context() as patch:
        waiting = AsyncMock(return_value="waiting_for_release")
        patch.setattr(db, "reserve_pinned_thread_idle_terminal_end", waiting)
        assert await session.flow() == {
            "status": "ending",
            "retirement_disposition": "ended",
            "retirement_permanent": True,
        }
    # The place went with the disk.
    named = {key: said for key, said in entry.items() if key != "kept_in"}
    assert await session.flow() == {**DELETED, "lost_uploads": [named]}
    assert session.disk_uid is None


@pytest.mark.asyncio
async def test_a_delete_asks_for_the_turn_and_the_files_at_once(db, monkeypatch):
    """One yes stops the turn and removes the files."""
    from orchestrator.services import thread_retirement

    session, _before = await _home(db, monkeypatch)
    place = "~/unsent-cloud-files/old-20261225T010000Z"
    entry = {"folder": "old", "count": 1, "files": ["draft.odt"], "kept_in": place}
    assert await record_files_put_aside(db, session.owner, {"folders": [entry]})
    for name, answer in (
        ("thread_turn_in_flight", True),
        ("_exact_stopped_pinned_agent_for_normal_end", False),
    ):
        monkeypatch.setattr(thread_retirement, name, AsyncMock(return_value=answer))
    turn = (
        "The agent is mid-turn on this session. Retry with force=true to end it anyway."
    )
    files = (
        f"Files of a cloud folder that were not uploaded are in {place} in the "
        "session's home folder. A permanent delete removes them. To keep them, "
        "resume the session if it has ended, and copy them."
    )

    for permanent, said in (
        (True, {"message": f"{turn} {files}", "folders": [entry]}),
        (False, {"message": turn}),
    ):
        with pytest.raises(HTTPException) as refused:
            await session.flow(permanent=permanent, force=False)
        assert refused.value.status_code == 409
        assert refused.value.detail == {"code": "turn_in_flight", **said}
    await session.refused(409, "turn_in_flight", force=False)


# --- a VM that appears while the Delete looks --------------------------------

#: The VM of a Session that was resumed. ``meanwhile``: the Resume came as late as the
#: VM, and the Delete is for the Session as it was before.
AFTER_THE_LAST_QUESTION = pytest.mark.parametrize(
    ("resumed", "code"),
    [
        ("before", (503, "vm_check_failed")),
        ("meanwhile", (409, "session_was_resumed")),
    ],
    ids=["before", "meanwhile"],
)


@pytest.mark.asyncio
async def test_a_delete_while_its_next_vm_is_made_leaves_the_disk(db, monkeypatch):
    """The Delete was refused, so the person has pressed Resume, and Delete again."""
    session = await _with_a_found_disk(db, monkeypatch, "at_rest")
    files = session.disk_uid
    session.repaired()
    is_read = await session.its_vm_is_being_made(monkeypatch, session.opens)
    session.after_the_first_question(monkeypatch, is_read)

    with pytest.raises(HTTPException) as answer:
        await session.flow()

    assert answer.value.detail["code"] == "vm_disk_unknown"
    await session.has_not_begun()
    session.runs(await session.record(), files)
    await session.names_the_claim()


@pytest.mark.asyncio
@pytest.mark.parametrize("account", [False, True])
@AFTER_THE_LAST_QUESTION
async def test_a_vm_that_comes_after_the_last_question_stops_the_delete(
    db, monkeypatch, resumed, code, account
):
    """Its own disk was there when it was asked. Begin has seen a VM on somebody's
    files. With nothing there before: the test of this name for the installation as
    the chart makes it."""
    session, _before = await _home(db, monkeypatch)
    if resumed == "before":
        assert await db.resume_thread(session.owner)

    def files_are_there_instead():
        session.the_disk_vanishes()
        session.cluster.make_disk(session.owner, str(uuid4()))
        session.cluster.volume_is_back(session.owner)

    async def a_vm_on_files():
        session.meanwhile = files_are_there_instead
        await session.opens()

    session.before_begin(monkeypatch, a_vm_on_files)
    options = {"leave_another_claim": True} if account else {}
    with pytest.raises(HTTPException) as answer:
        await session.flow(**options)

    assert (answer.value.status_code, answer.value.detail["code"]) == code
    await session.has_not_begun()
    files = session.disk_uid
    session.runs(await session.record(), files)
    if not account:
        await session.names_the_claim()
        return
    session.cluster.machines_stop()
    assert await session.flow(**options) == DELETED
    assert session.disk_uid == files


@pytest.mark.asyncio
async def test_a_claim_that_comes_after_the_last_question_is_named(db, monkeypatch):
    """No VM of the Session is there, so its record says nothing new. The Delete has
    begun then, and waits until an administrator has deleted the claim."""
    session, _before = await _home(db, monkeypatch)

    async def is_put_back():
        session.cluster.put_claim_back(session.owner)

    session.before_begin(monkeypatch, is_put_back)
    for _ in range(2):
        with pytest.raises(HTTPException) as answer:
            await session.flow()
        assert (answer.value.status_code, answer.value.detail["code"]) == (
            503,
            "pinned_retirement_retry_pending",
        )
        message = answer.value.detail["message"]
        assert session.claim in message and session.disk_uid in message

    session.the_disk_vanishes()
    assert await session.flow() == DELETED


# --- a VM of the durable creation --------------------------------------------


@pytest.mark.asyncio
async def test_a_durable_disk_that_was_replaced_is_never_left(db, monkeypatch, caplog):
    """The database lets such a Session go only once its disk is gone, so a Delete that
    leaves the disk would never end. An account waits for an operator too."""
    session, before = await _home(db, monkeypatch)
    await session.writes({**before, "creation_request_id": str(uuid4())})
    session.the_disk_vanishes()
    session.cluster.make_disk(session.owner, str(uuid4()))
    caplog.clear()

    for _ in range(2):
        await session.refused(409, "vm_disk_unknown", leave_another_claim=True)

    (line,) = [
        record.getMessage()
        for record in caplog.records
        if record.name == session_vm_disk_delete.__name__
    ]
    assert session.claim in line and session.disk_uid in line


@pytest.mark.asyncio
@pytest.mark.parametrize("retained", [None, "a-resume"])
async def test_the_cancelled_start_of_a_durable_vm_does_not_take_a_marked_disk(
    retained,
):
    """No Delete begins like that. If one did, it would keep the disk."""
    nobody = AsyncMock()
    operations = PinnedRetirementOperations(
        SimpleNamespace(store=nobody, vm_provisioner=nobody, recovery_store=nobody)
    )
    source = {
        "request_id": str(uuid4()),
        "retained_resume_id": retained,
        "captured_vm": {"rootdisk_found": True},
    }
    # As Begin writes it for such a creation.
    context = {"thread_id": str(uuid4()), "vm": None, "vm_creation_source": source}

    assert not await operations._settle_vm_creation_source(
        {"permanent": True, "context": context}
    )

    assert nobody.mock_calls == []
