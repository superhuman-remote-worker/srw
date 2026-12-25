"""The End of a Session saves the files of a VM that takes its disk along.

On the installation as the chart makes it (``persistentRootdisk`` off) the disk goes
with its VM. So the End saves first, and while that fails the VM stays and the End is
open. A person who deletes the Session gives the files up. Where the disk outlives its
VM, nothing is saved: the next VM starts on it.

Real: PostgreSQL, the End flow that the route calls, the detector that goes on with an
open End, the orchestrator and the controller, signed answers included. Faked: the
Kubernetes API, the guest and the snapshot store.
"""
# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import json
import logging
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
from fastapi import HTTPException

from orchestrator import main
from orchestrator.application import controls
from orchestrator.services import stale_agent_detector, thread_retirement
from orchestrator.services import snapshot_service as snapshot_module
from orchestrator.services import vm_provisioner as vm_module
from orchestrator.services.managed_repository_process_retirement import WorkspaceSilent
from orchestrator.services.session_vm_final_save import (
    accepted_deletes,
    why_it_is_held,
)
from orchestrator.services.cloud_mount_status import record_files_put_aside
from orchestrator.services.thread_projection import redact_thread_metadata
from orchestrator.services.vm_thread_legacy_absence import VM_TAKES_DISK_ALONG_MESSAGE
from tests.test_job_vm_final_save_real_postgres import Store as JobStore
from tests.test_session_delete_default_installation_real_postgres import (
    NEEDS_HELP,
    SETTLE_S,
    STILL_GOING,
    Default,
    _default,
    _on_the_files,
    _second_vm,
    db,  # noqa: F401
    no_wait,  # noqa: F401
    nothing_said,  # noqa: F401
)
from tests.test_session_delete_leaves_a_found_disk_real_postgres import (
    DELETED,
    _home,
)
from tests.test_vm_lifecycle_cleanup_real_postgres import (
    _schema_applied,  # noqa: F401
    controller_settings,  # noqa: F401
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    profiled_idle_image_policy,  # noqa: F401
)

ENDED = {"status": "ended"}
ASLEEP = {"status": "suspended"}
#: What puts a Session to sleep when nobody has come back to it (``session_attention``).
SLEEP = {"settle_status": "suspended", "by_a_person": False}
ENDING = {
    "status": "ending",
    "retirement_disposition": "ended",
    "retirement_permanent": True,
}


class Store(JobStore):
    """The same store for the VM of a Session. ``deleted``: whose archives went."""

    def __init__(self, db):
        super().__init__(db)
        self.deleted: list[str] = []
        self.merges = db.merge_thread_snapshot_context
        self.db = SimpleNamespace(merge_snapshot_context=self.merges)
        self.happened: list[str] = []

    async def snapshot_is_stored(self, owner_id, *, size, entity_type):
        assert entity_type == "threads"
        return await super().snapshot_is_stored(owner_id, size=size)

    async def capture_vm_snapshot(self, **kwargs):
        assert kwargs["entity_type"] == "threads"
        assert kwargs["strict_terminal"] is True
        if not self.is_available:
            return False
        self.happened.append("save")
        return await super().capture_vm_snapshot(**kwargs)

    async def delete_snapshot(self, owner_id, entity_type="jobs"):
        assert entity_type == "threads"
        self.deleted.append(owner_id)
        return self.is_available


class Ending(Default):
    """The Session, its store, and what goes on without a person."""

    store = None

    def the_guest(self, *, answers):
        """One that does not answer is silent here, and not one that refuses."""

        async def asked(*, silence_raises=False, **_endpoint):
            if silence_raises and not answers:
                raise WorkspaceSilent
            return answers

        self.monkeypatch.setattr(
            vm_module, "retire_managed_repository_processes", asked
        )

    def has_a_store(self, store):
        """``None``: none is configured. The service is there all the same."""
        self.store = store
        service = store or snapshot_module.SnapshotService()
        self.provisioner._snapshot_service = service
        self.monkeypatch.setattr(snapshot_module, "snapshot_service", service)

    def notes_the_delete_of_its_vm(self):
        delete, happened = self.cluster._delete, self.store.happened

        def noted(kind, name, body=None):
            if kind == "virtualmachines":
                happened.append("delete")
            return delete(kind, name, body)

        self.monkeypatch.setattr(self.cluster, "_delete", noted)

    async def ends_once(self, **options):
        """What the route answers: ``(status, code)`` of an error, or the body.
        A person's, unless ``options`` say otherwise."""
        if "ahead_of_permanent_delete" not in options:
            options = {"by_a_person": True} | options
        try:
            return await self.flow(permanent=False, **options)
        except HTTPException as exc:
            return exc.status_code, exc.detail["code"]

    async def ends_at_last(self, tries=4):
        """The machine of a VM takes a moment to stop."""
        for _ in range(tries):
            if await self.ends_once() == ENDED:
                assert not self.vm_there and self.disk_uid is None
                assert all(done for _s, done, _c in await self.clean_ups(self.owner))
                return
            await self.time_passes()
        pytest.fail("The End never finishes")

    async def time_passes(self):
        """And its guest was silent all that time, if it was before. The machine of a
        VM that nobody has deleted stays."""
        with self.monkeypatch.context() as still_there:
            if self.vm_there:
                still_there.setattr(self.cluster, "machines_stop", lambda: None)
            await super().time_passes()
        await self.db.execute(
            "UPDATE threads SET metadata=jsonb_set(metadata,'{vm_end,silent,since}',"
            "to_jsonb((metadata#>>'{vm_end,silent,since}')::float-$2::float)) "
            "WHERE id=$1 AND metadata#>'{vm_end,silent,since}' IS NOT NULL",
            UUID(self.owner),
            float(SETTLE_S),
        )

    async def is_held(self, before):
        """The VM and its disk are there, nothing is admitted, and the End is open."""
        assert self.vm_there and self.disk_uid == before["rootdisk_pvc_uid"]
        assert await self.open_clean_ups() == []
        thread = await self.db.get_thread(self.owner)
        assert thread["runtime_retirement_token"] is not None
        assert thread["status"] not in ("ended", "ending")

    async def open_clean_ups(self):
        return [
            source for source, done, _c in await self.clean_ups(self.owner) if not done
        ]

    async def writes_into(self, key, **changes):
        await self.db.execute(
            "UPDATE threads SET metadata=jsonb_set(metadata,$2::text[],"
            "metadata#>$2::text[]||$3::jsonb) WHERE id=$1",
            UUID(self.owner),
            ["vm_end", key],
            json.dumps(changes),
        )

    async def the_pause_is_over(self):
        await self.writes_into("held_end", retry_at=0)

    async def detector_passes(self, times=1):
        """The detector of the server, that long after the End began."""
        self.monkeypatch.setattr(
            stale_agent_detector, "PINNED_RETIREMENT_RETRY_GRACE_SECONDS", 0
        )
        dependencies = controls.stale_agent_detector_dependencies(
            main.app.state.resources
        )
        for _ in range(times):
            stopped = asyncio.Event()

            async def last_step(**_kwargs):
                stopped.set()
                return 0

            with self.monkeypatch.context() as once:
                once.setattr(self.db, "gc_offline_agents", last_step)
                await asyncio.wait_for(
                    stale_agent_detector.stale_agent_detector(
                        stopped, dependencies=dependencies
                    ),
                    30,
                )
            await self.time_passes()

    async def said_now(self, caplog):
        """What the log has told an operator about this Session and its VM."""
        lines = [
            record.getMessage()
            for record in caplog.records
            if record.levelno >= logging.WARNING
            and record.name.rpartition(".")[2]
            in ("session_vm_final_save", "session_vm_disk_delete")
            and self.owner in record.getMessage()
        ]
        caplog.clear()
        return lines


async def _ending(db, monkeypatch, session=None):
    """On the default installation, with a VM that was used, and a store."""
    session = session or await _default(db, monkeypatch)
    session.__class__ = Ending
    session.has_a_store(Store(db))
    session.notes_the_delete_of_its_vm()
    return session


def _nobody_says_it(session):
    session.monkeypatch.setattr(
        session.provisioner, "vm_takes_its_disk", AsyncMock(return_value=None)
    )


# --- the save ----------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("answer", ["owns", "no_answer"])
async def test_the_end_saves_first(db, monkeypatch, caplog, answer):
    session = await _ending(db, monkeypatch)
    vm = await session.record()
    clean_ups = len(await session.clean_ups(session.owner))
    if answer == "no_answer":
        _nobody_says_it(session)

    assert await session.ends_once() == STILL_GOING
    assert session.store.happened == ["save", "delete"]
    token = (await db.get_thread(session.owner))["runtime_retirement_token"]
    mark = json.loads((await db.get_thread(session.owner))["metadata"])["vm_end"][
        "final_save"
    ]
    assert mark["retirement"] == str(token)
    assert {
        key: mark[key] for key in ("provision_generation", "vm_uid", "pvc_uid")
    } == {
        "provision_generation": vm["provision_generation"],
        "vm_uid": vm["vm_uid"],
        "pvc_uid": vm["rootdisk_pvc_uid"],
    }
    assert mark["saved_at"] and mark["began_at"] <= mark["saved_at"]

    if answer == "no_answer":
        return
    # Its machine has stopped. Nothing is saved twice.
    await session.ends_at_last()
    assert session.store.happened.count("save") == 1
    assert len(await session.clean_ups(session.owner)) == clean_ups + 1
    assert await session.said_now(caplog) == []


@pytest.mark.asyncio
async def test_a_disk_that_outlives_its_vm_is_not_saved(db, monkeypatch):
    session, _before = await _home(db, monkeypatch)
    disk = session.disk_uid
    session.runs(await session.opens(), disk)
    await session.writes(
        await session.record() | {"ssh_verified_at": "2026-12-24T09:00:00+00:00"}
    )
    session.cluster.machines_stop()
    store = Store(db)
    session.provisioner._snapshot_service = store

    assert await session.flow(permanent=False) == ENDED

    assert store.saves == [] and session.disk_uid == disk
    assert (await session.record())["rootdisk"] == "kept"


@pytest.mark.asyncio
async def test_without_a_store_the_end_goes_on_and_says_so_once(
    db, monkeypatch, caplog
):
    session = await _ending(db, monkeypatch)
    session.has_a_store(None)
    caplog.clear()

    await session.ends_at_last()

    (line,) = await session.said_now(caplog)
    assert f"agent-vm-{session.owner}" in line and "no snapshot store" in line


@pytest.mark.asyncio
@pytest.mark.parametrize("guest", ["answers", "silent"])
async def test_an_ended_session_says_that_nothing_was_saved(db, monkeypatch, guest):
    session = await _ending(db, monkeypatch)

    async def says():
        shown = redact_thread_metadata(dict(await db.get_thread(session.owner)))
        return shown.get("vm_files_not_saved")

    session.has_a_store(None)
    if guest == "silent":
        session.the_guest(answers=False)
    assert await says() is None
    await session.ends_at_last()
    assert await says() == "no_snapshot_store"

    # Its next life is another one, and with a store nothing is lost.
    assert await db.resume_thread(session.owner)
    assert await says() is None
    await session.gets_a_vm()
    await session.its_vm_boots()
    session.the_guest(answers=True)
    session.has_a_store(Store(db))
    await session.ends_at_last()
    assert len(session.store.saves) == 1 and await says() is None


FAILS = pytest.mark.parametrize(
    "how", ["says_no", "raises", "store_down", "not_stored", "store_silent"]
)


def _breaks(session, how):
    """From now on no save works. Returns what repairs it."""
    store = session.store
    if how == "says_no":
        store.works = False
    elif how == "raises":
        store.strict = OSError("the connection was reset")
    elif how == "store_down":
        store.is_available, store.needs_reprobe = False, True
        store.stored = RuntimeError("the store has not answered its probe")
    elif how == "not_stored":
        store.stored = False
    else:
        store.stored = TimeoutError("no answer")

    def repaired():
        store.works = store.strict = store.stored = store.is_available = True
        store.needs_reprobe = False

    return repaired


@pytest.mark.asyncio
@FAILS
@pytest.mark.parametrize("who", ["person", "detector"])
async def test_a_save_that_fails_holds_the_end(db, monkeypatch, caplog, how, who):
    session = await _ending(db, monkeypatch)
    vm = await session.record()
    repaired = _breaks(session, how)

    with pytest.raises(HTTPException) as answer:
        await session.flow(permanent=False)
    assert (answer.value.status_code, answer.value.detail["code"]) == STILL_GOING
    assert f"agent-vm-{session.owner}" in answer.value.detail["message"]
    await session.is_held(vm)
    for _ in range(2):
        await session.the_pause_is_over()
        await session.detector_passes()
        await session.is_held(vm)
    (line,) = await session.said_now(caplog)
    assert f"agent-vm-{session.owner}" in line and "Delete the session" in line
    assert "delete" not in session.store.happened

    repaired()
    await session.the_pause_is_over()
    if who == "person":
        await session.ends_at_last()
    else:
        await session.detector_passes(3)
        assert (await db.get_thread(session.owner))["status"] == "ended"
        assert not session.vm_there
    assert session.store.happened[-2:] == ["save", "delete"]
    assert await session.said_now(caplog) == []


@pytest.mark.asyncio
async def test_the_pause_between_two_saves(db, monkeypatch):
    session = await _ending(db, monkeypatch)
    session.store.works = False
    now = [1_800_000_000.0]
    monkeypatch.setattr("time.time", lambda: now[0])

    for minutes in (1, 2, 4, 8):
        saves = len(session.store.saves)
        assert await session.ends_once() == STILL_GOING
        assert len(session.store.saves) == saves + 1
        now[0] += 60 * minutes - 1
        assert await session.ends_once() == STILL_GOING
        assert len(session.store.saves) == saves + 1
        now[0] += 1


@pytest.mark.asyncio
@pytest.mark.parametrize("other", ["token", "generation", "vm", "disk", "try"])
async def test_a_save_of_something_else_does_not_count(db, monkeypatch, other):
    session = await _ending(db, monkeypatch)
    session.store.stored = TimeoutError("no answer")
    assert await session.ends_once() == STILL_GOING
    assert len(session.store.saves) == 1
    session.store.stored = True
    key = {
        "token": "retirement",
        "generation": "runtime_generation",
        "vm": "vm_uid",
        "disk": "pvc_uid",
        "try": "saved_at",
    }[other]
    await session.writes_into(
        "final_save", **{key: None if other == "try" else str(uuid4())}
    )
    await session.the_pause_is_over()

    assert await session.ends_once() == STILL_GOING

    assert session.store.happened == ["save", "save", "delete"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "at", ["before_the_save", "before_the_mark", "before_the_clean_up"]
)
async def test_a_crash(db, monkeypatch, at):
    """Whatever was not proven is saved again. What was is not."""
    session = await _ending(db, monkeypatch)
    vm = await session.record()

    class Killed(BaseException):
        pass

    async def dies(*_args, **_kwargs):
        raise Killed

    if at == "before_the_save":
        session.store.during = dies
    elif at == "before_the_mark":
        session.store.after = dies
    else:
        monkeypatch.setattr(session.store, "snapshot_is_stored", dies)
    with pytest.raises(Killed):
        await session.ends_once()
    await session.is_held(vm)

    session.store.during = session.store.after = None
    vars(session.store).pop("snapshot_is_stored", None)
    await session.the_pause_is_over()
    await session.ends_at_last()

    saves = 1 if at == "before_the_clean_up" else 2
    assert session.store.happened == ["save"] * saves + ["delete"]


@pytest.mark.asyncio
async def test_a_vm_that_never_had_a_machine_has_nothing_to_save(
    db, monkeypatch, caplog
):
    """No node had room for it, and the person gives up."""
    session = await _ending(db, monkeypatch)
    await session.ends_at_last()
    session.store.happened.clear()
    await session.gets_a_vm()
    for key in list(session.cluster.objects):
        if key[0] in ("pod", "virtualmachineinstances"):
            del session.cluster.objects[key]
    vm = await session.record()
    await session.writes({k: v for k, v in vm.items() if k != "last_launcher"})
    session.the_guest(answers=False)
    caplog.clear()

    await session.ends_at_last()

    assert session.store.happened == ["delete"]
    assert await session.said_now(caplog) == []


@pytest.mark.asyncio
async def test_an_older_archive_stays_while_the_end_is_held(db, monkeypatch):
    """The clean-up of old archives does not take it: the End is not finished."""
    session = await _ending(db, monkeypatch)
    await session.store.capture_vm_snapshot(
        job_id=session.owner,
        entity_type="threads",
        strict_terminal=True,
        capture_authority=AsyncMock(return_value=True),
    )
    session.store.works = False
    assert await session.ends_once() == STILL_GOING
    later = datetime.now(timezone.utc) + timedelta(days=1)

    async def goes():
        return await db.mark_snapshot_expired(
            session.owner, entity_type="threads", cutoff=later, expired_at=later
        )

    assert not await goes()

    session.store.works = True
    await session.the_pause_is_over()
    await session.ends_at_last()
    assert await goes()


# --- a person gives the files up ---------------------------------------------


async def _held(db, monkeypatch, why):
    """An open End that waits for a save. ``silent``: its second VM does not boot."""
    if why == "silent":
        session = await _ending(db, monkeypatch, await _second_vm(db, monkeypatch))
    else:
        session = await _ending(db, monkeypatch)
        _breaks(session, why)
    assert await session.ends_once() == STILL_GOING
    assert session.vm_there
    return session


@pytest.mark.asyncio
@pytest.mark.parametrize("why", ["says_no", "store_down", "silent"])
@pytest.mark.parametrize("who", ["person", "detector"])
async def test_a_delete_gets_through_a_held_end(db, monkeypatch, why, who):
    session = await _held(db, monkeypatch, why)
    saves = len(session.store.saves)

    if who == "person":
        # Again and again, until it is gone.
        for _ in range(8):
            answer = await session.flow()
            if answer == DELETED:
                break
            assert answer == ENDING
            await session.time_passes()
    else:
        assert await session.flow() == ENDING
        for _ in range(8):
            await session.time_passes()
            await session.detector_passes()

    assert await db.get_thread(session.owner) is None
    assert session.disk_uid is None and not session.vm_there
    assert len(session.store.saves) == saves
    assert await session.open_clean_ups() == []


@pytest.mark.asyncio
async def test_a_delete_asks_before_it_gives_the_files_up(db, monkeypatch):
    """A message put a file aside that was not uploaded. The End goes on with its save
    until the person says that the file may go."""
    session = await _ending(db, monkeypatch)
    place = "~/unsent-cloud-files/old-20261225T010000Z"
    entry = {"folder": "old", "count": 1, "files": ["draft.odt"], "kept_in": place}
    assert await record_files_put_aside(db, session.owner, {"folders": [entry]})
    _breaks(session, "says_no")
    assert await session.ends_once() == STILL_GOING

    assert place in await session.refused(409, "cloud_uploads_pending", force=False)

    assert await session.flow() == ENDING
    for _ in range(8):
        await session.time_passes()
        await session.detector_passes()
    assert await db.get_thread(session.owner) is None


@pytest.mark.asyncio
async def test_a_delete_that_was_accepted_goes_on_after_a_crash(db, monkeypatch):
    """The End is finished, and the server died before the Delete began."""
    session = await _held(db, monkeypatch, "says_no")
    begins = db.begin_pinned_thread_retirement

    async def dies(*args, permanent, **kwargs):
        if permanent:
            raise asyncio.CancelledError
        return await begins(*args, permanent=permanent, **kwargs)

    with monkeypatch.context() as once:
        once.setattr(db, "begin_pinned_thread_retirement", dies)
        assert await session.flow() == ENDING
        await session.time_passes()
        with pytest.raises(asyncio.CancelledError):
            await session.flow()
    assert (await db.get_thread(session.owner))["status"] == "ended"

    await session.detector_passes(2)

    assert await db.get_thread(session.owner) is None


@pytest.mark.asyncio
async def test_a_session_that_was_resumed_is_not_deleted_afterwards(db, monkeypatch):
    session = await _held(db, monkeypatch, "says_no")
    assert await session.flow() == ENDING
    await session.time_passes()
    assert await session.ends_once() == ENDED
    assert await db.resume_thread(session.owner)

    await session.detector_passes(2)

    assert (await db.get_thread(session.owner))["status"] != "ended"
    await session.gets_a_vm()
    await session.its_vm_boots()
    session.store.works = True
    await session.ends_at_last()
    await session.detector_passes(2)
    assert (await db.get_thread(session.owner))["status"] == "ended"


@pytest.mark.asyncio
@pytest.mark.parametrize("who", ["person", "detector"])
async def test_a_resume_right_before_the_accepted_delete_wins(db, monkeypatch, who):
    """After the last look at the row, and before the Delete begins."""
    session = await _held(db, monkeypatch, "says_no")
    assert await session.flow() == ENDING
    await session.time_passes()
    begins, resumed = db.begin_pinned_thread_retirement, []

    async def comes_late(*args, permanent, **kwargs):
        if permanent and not resumed:
            resumed.append(await db.resume_thread(session.owner))
        return await begins(*args, permanent=permanent, **kwargs)

    monkeypatch.setattr(db, "begin_pinned_thread_retirement", comes_late)
    if who == "person":
        with pytest.raises(HTTPException) as answer:
            await session.flow()
        assert answer.value.status_code == 409
    else:
        assert await session.ends_once() == ENDED
        await session.detector_passes()

    assert resumed == [True]
    after = await db.get_thread(session.owner)
    assert after["status"] not in ("ended", "ending")
    assert after["runtime_retirement_token"] is None
    await session.detector_passes(2)
    assert await db.get_thread(session.owner) is not None


async def _held_sleep(db, monkeypatch):
    """The server puts the Session to sleep, and the VM cannot be saved."""
    session = await _ending(db, monkeypatch)
    _breaks(session, "says_no")
    assert await session.ends_once(**SLEEP) == STILL_GOING
    assert session.vm_there
    return session


@pytest.mark.asyncio
@pytest.mark.parametrize("who", ["person", "detector", "after_a_crash"])
async def test_a_delete_gets_through_a_held_sleep(db, monkeypatch, who):
    session = await _held_sleep(db, monkeypatch)
    begins = db.begin_pinned_thread_retirement

    async def dies(*args, permanent, **kwargs):
        if permanent:
            raise asyncio.CancelledError
        return await begins(*args, permanent=permanent, **kwargs)

    assert await session.flow() == ENDING
    if who == "person":
        for _ in range(4):
            await session.time_passes()
            if await session.flow() == DELETED:
                break
    else:
        if who == "after_a_crash":
            await session.time_passes()
            with monkeypatch.context() as once:
                once.setattr(db, "begin_pinned_thread_retirement", dies)
                with pytest.raises(asyncio.CancelledError):
                    await session.flow()
            assert (await db.get_thread(session.owner))["status"] == "suspended"
        await session.detector_passes(4)

    assert await db.get_thread(session.owner) is None
    assert not session.vm_there and session.disk_uid is None


@pytest.mark.asyncio
async def test_a_delete_of_an_earlier_life_does_not_reach_the_end_of_the_next(
    db, monkeypatch
):
    """It began before the first End was done, and its turn comes late. Somebody has
    resumed the Session since, and that life ends just now."""
    session = await _ending(db, monkeypatch)
    earlier = dict(await db.get_thread(session.owner))
    await session.ends_at_last()
    assert await db.resume_thread(session.owner)
    await session.gets_a_vm()
    await session.its_vm_boots()
    session.the_guest(answers=True)
    session.has_a_store(Store(db))
    session.store.works = False
    vm = await session.record()
    assert await session.ends_once() == STILL_GOING
    await session.is_held(vm)
    before = dict(await db.get_thread(session.owner))

    end = controls.thread_retirement_operations(main.app.state.resources)
    with pytest.raises(HTTPException) as answer:
        await end.end_thread_flow(session.owner, earlier, permanent=True, force=True)

    assert answer.value.status_code == 409
    assert "it was resumed in the meantime" in answer.value.detail["message"]
    assert dict(await db.get_thread(session.owner)) == before

    # Its files are saved, and it stays.
    session.store.works = True
    await session.the_pause_is_over()
    await session.ends_at_last()
    await session.detector_passes(2)
    # The try that failed, and the one that this End has waited for.
    assert len(session.store.saves) == 2
    assert (await db.get_thread(session.owner))["status"] == "ended"


async def _is_resumed(session):
    """Its End has finished, and the next VM runs."""
    if (await session.db.get_thread(session.owner))["status"] != "ended":
        session.store.works = True
        await session.ends_at_last()
    assert await session.db.resume_thread(session.owner)
    await session.gets_a_vm()
    await session.its_vm_boots()
    return dict(await session.db.get_thread(session.owner))


async def _clicks_until_it_is_gone(session):
    for _ in range(4):
        try:
            if await session.flow() == DELETED:
                break
        except HTTPException as exc:
            assert (exc.status_code, exc.detail["code"]) == STILL_GOING
        await session.time_passes()
    assert await session.db.get_thread(session.owner) is None
    assert not session.vm_there and session.disk_uid is None


async def _was_not_deleted(session, resumed, answer):
    """It runs as before, with its disk. Another click deletes it."""
    assert answer.value.status_code == 409
    assert answer.value.detail["code"] == "session_was_resumed"
    assert dict(await session.db.get_thread(session.owner)) == resumed
    assert session.vm_there and session.disk_uid is not None
    await _clicks_until_it_is_gone(session)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "met,when",
    [
        ("an_open_end", "it_asks_for_the_disk"),
        ("an_ended_session", "it_asks_for_the_disk"),
        ("an_ended_session", "it_begins"),
    ],
)
async def test_a_delete_does_not_reach_a_session_that_was_resumed(
    db, monkeypatch, met, when
):
    """The End that it met has finished since, or was done. The next life is not
    ending, it just runs."""
    if met == "an_open_end":
        session = await _held(db, monkeypatch, "says_no")
        await session.the_pause_is_over()
    else:
        session = await _ending(db, monkeypatch)
        await session.ends_at_last()
    where, name = (
        (thread_retirement, "refuse_over_a_found_disk")
        if when == "it_asks_for_the_disk"
        else (db, "begin_pinned_thread_retirement")
    )
    goes_on, resumed = getattr(where, name), []

    async def meanwhile(*args, **kwargs):
        if not resumed and kwargs.get("permanent", True):
            resumed.append({})
            resumed[0] = await _is_resumed(session)
        return await goes_on(*args, **kwargs)

    monkeypatch.setattr(where, name, meanwhile)
    with pytest.raises(HTTPException) as answer:
        await session.flow()

    await _was_not_deleted(session, resumed[0], answer)


@pytest.mark.asyncio
async def test_a_delete_over_a_held_end_does_not_end_the_next_life(db, monkeypatch):
    """It has noted itself with that End. Somebody else finishes it first."""
    session = await _held(db, monkeypatch, "says_no")
    begins, resumed = db.begin_pinned_thread_retirement, []

    async def meanwhile(*args, **kwargs):
        if not resumed:
            resumed.append({})
            await session.time_passes()
            resumed[0] = await _is_resumed(session)
        return await begins(*args, **kwargs)

    monkeypatch.setattr(db, "begin_pinned_thread_retirement", meanwhile)
    with pytest.raises(HTTPException) as answer:
        await session.flow()

    await _was_not_deleted(session, resumed[0], answer)


@pytest.mark.asyncio
@pytest.mark.parametrize("done", [False, True], ids=["begun", "done"])
async def test_a_delete_that_somebody_else_goes_on_with_is_no_resume(
    db, monkeypatch, done
):
    """Two clicks, or a click and the detector. Both are for the same Session."""
    session = await _held(db, monkeypatch, "says_no")
    assert await session.flow() == ENDING
    await session.time_passes()
    looks, others = thread_retirement.accepted_deletes, []

    async def after_another(*args, **kwargs):
        if not others:
            others.append(None)
            if done:
                others[0] = await session.flow()
            else:
                begun = await db.begin_pinned_thread_retirement(
                    session.owner, permanent=True
                )
                others[0] = begun["state"]
        return await looks(*args, **kwargs)

    monkeypatch.setattr(thread_retirement, "accepted_deletes", after_another)
    answer = await session.flow()

    if done:
        assert (others, answer) == ([DELETED], DELETED)
    else:
        assert (others, answer) == (["pending"], ENDING)
        await _clicks_until_it_is_gone(session)
    assert await db.get_thread(session.owner) is None


@pytest.mark.asyncio
async def test_a_delete_goes_on_when_the_sleep_that_it_met_has_come(db, monkeypatch):
    """A sleep that settles makes a new life too. Nobody has resumed that one."""
    session = await _held_sleep(db, monkeypatch)
    before = dict(await db.get_thread(session.owner))
    asks, lives = thread_retirement.refuse_over_a_found_disk, []

    async def meanwhile(*args, **kwargs):
        if not lives:
            session.store.works = True
            await session.the_pause_is_over()
            for _ in range(4):
                if await session.ends_once(**SLEEP) == ASLEEP:
                    break
                await session.time_passes()
            asleep = await db.get_thread(session.owner)
            assert asleep["status"] == "suspended"
            lives.append(asleep["runtime_generation"])
        return await asks(*args, **kwargs)

    monkeypatch.setattr(thread_retirement, "refuse_over_a_found_disk", meanwhile)

    assert await session.flow() == DELETED
    assert lives[0] != before["runtime_generation"]
    assert await db.get_thread(session.owner) is None
    assert not session.vm_there and session.disk_uid is None


@pytest.mark.asyncio
async def test_a_session_that_was_woken_is_not_deleted_afterwards(db, monkeypatch):
    """It slept, its accepted Delete never began, and it is ended later on."""
    session = await _held_sleep(db, monkeypatch)
    assert await session.flow() == ENDING
    await session.time_passes()
    assert await session.ends_once(**SLEEP) == ASLEEP
    await db.execute(
        "UPDATE threads SET status='created' WHERE id=$1", UUID(session.owner)
    )

    await session.detector_passes(2)
    assert await session.ends_once() == ENDED
    await session.detector_passes(2)

    assert (await db.get_thread(session.owner))["status"] == "ended"


@pytest.mark.asyncio
async def test_a_delete_over_a_held_sleep_leaves_a_session_that_is_being_woken(
    db, monkeypatch
):
    """Its next agent is attached first, and only says later that it is awake."""
    session = await _held_sleep(db, monkeypatch)
    assert await session.flow() == ENDING
    await session.time_passes()
    assert await session.ends_once(**SLEEP) == ASLEEP
    (accepted,) = await accepted_deletes(db, session.owner)
    assert accepted["id"] == session.owner

    agent = await db.fetchval(
        "INSERT INTO agents(config_name,hostname,status) "
        "VALUES('session_base',$1,'ready') RETURNING id",
        f"wakes-{session.owner}",
    )
    async with db.acquire() as conn, conn.transaction():
        # Without its Pod, which the database asks for and this query does not.
        await conn.execute("SET LOCAL session_replication_role=replica")
        await conn.execute(
            "UPDATE threads SET agent_id=$2,runtime_attach_token=gen_random_uuid() "
            "WHERE id=$1",
            UUID(session.owner),
            agent,
        )

    assert (await db.get_thread(session.owner))["status"] == "suspended"
    assert await accepted_deletes(db, session.owner) == []


@pytest.mark.asyncio
@pytest.mark.parametrize("who", ["person", "account"])
async def test_an_end_gets_through_a_held_sleep(db, monkeypatch, who):
    """A person's waits for the save too, and is told so. An account does not wait."""
    how = {"ahead_of_permanent_delete": True} if who == "account" else {}
    session = await _held_sleep(db, monkeypatch)
    if who == "person":
        assert await session.ends_once() == STILL_GOING
        assert session.vm_there
        session.store.works = True
        await session.the_pause_is_over()

    for _ in range(4):
        await session.time_passes()
        if await session.ends_once(**how) == ENDED:
            break

    assert (await db.get_thread(session.owner))["status"] == "ended"
    assert not session.vm_there and session.disk_uid is None


@pytest.mark.asyncio
async def test_the_delete_takes_the_archive_of_the_end(db, monkeypatch):
    session = await _ending(db, monkeypatch)
    await session.ends_at_last()
    session.store.is_available, session.store.needs_reprobe = False, True
    with pytest.raises(HTTPException) as answer:
        await session.flow()
    assert (answer.value.status_code, answer.value.detail["code"]) == STILL_GOING

    session.store.is_available, session.store.needs_reprobe = True, False
    assert await session.flow() == DELETED

    assert session.owner in session.store.deleted


@pytest.mark.asyncio
async def test_a_delete_does_not_wait_for_a_save_that_runs(db, monkeypatch):
    session = await _ending(db, monkeypatch)
    vm, answers = await session.record(), []

    async def deleted_meanwhile():
        answers.append(await session.flow())

    session.store.during = deleted_meanwhile

    # The person who ended it is told that it goes on. Nobody waits for the save.
    assert await session.ends_once() == STILL_GOING
    assert answers == [ENDING]
    await session.is_held(vm)
    session.store.during = None
    for _ in range(6):
        await session.detector_passes()
    assert await db.get_thread(session.owner) is None
    assert session.store.happened.count("save") == 1


@pytest.mark.asyncio
async def test_what_the_page_shows_of_a_held_end(db, monkeypatch):
    session = await _held(db, monkeypatch, "says_no")
    resume = controls.thread_resume_operations(main.app.state.resources)

    async def shown():
        return redact_thread_metadata(dict(await db.get_thread(session.owner)))

    before = await shown()
    vm = before["metadata"]["vm"]
    assert vm and "vm_end" not in before["metadata"]
    assert before["runtime_retirement_pending"] is True
    assert before["retirement_permanent"] is False
    with pytest.raises(HTTPException) as answer:
        await resume.resume_thread(
            session.owner, {}, await db.get_thread(session.owner)
        )
    assert (answer.value.status_code, answer.value.detail["code"]) == (
        409,
        "session_ending",
    )
    assert f"agent-vm-{session.owner}" in answer.value.detail["message"]

    # Deleted: until it is gone, and also between the End and the Delete.
    assert await session.flow() == ENDING
    assert (await shown())["retirement_permanent"] is True
    await session.time_passes()
    assert await session.ends_once() == ENDED
    after = await shown()
    assert after["runtime_retirement_pending"] and after["retirement_permanent"]


@pytest.mark.asyncio
@pytest.mark.parametrize("guest", ["answers", "silent"])
@pytest.mark.parametrize("disk", ["goes", "stays"])
async def test_the_end_is_not_done_before_the_disk_is_gone(
    db, monkeypatch, caplog, disk, guest
):
    """Kubernetes deletes it a little after its VM, and a Resume would meet it.
    ``stays``: somebody has taken it off its VM, so it never goes."""
    session = await _ending(db, monkeypatch)
    claim = ("pvc", session.claim)
    going = session.cluster.objects[claim]
    if guest == "silent":
        session.has_a_store(None)
        session.the_guest(answers=False)
        # Silent for long enough, deleted, and proven to have stopped.
        for _ in range(3):
            assert await session.ends_once() == STILL_GOING
            await session.time_passes()
    else:
        assert await session.ends_once() == STILL_GOING
        session.cluster.machines_stop()
    session.cluster.objects[claim] = going
    caplog.clear()

    for _ in range(2):
        assert await session.ends_once() == STILL_GOING
        assert not session.vm_there and await session.open_clean_ups()
    assert not await db.resume_thread(session.owner)
    assert "is still there" not in caplog.text
    # Every End here waits some seconds for it. That is no error.
    assert [r.message for r in caplog.records if r.exc_info] == []

    if disk == "goes":
        del session.cluster.objects[claim]
    else:
        since = time.time() - SETTLE_S - 1
        await session.writes_into("disk_goes", since=since)
    assert await session.ends_once() == ENDED
    assert await session.open_clean_ups() == []
    assert ("is still there" in caplog.text) is (disk == "stays")


@pytest.mark.asyncio
async def test_a_delete_over_a_held_end_does_not_wait_for_the_disk(db, monkeypatch):
    session = await _held(db, monkeypatch, "says_no")
    claim = ("pvc", session.claim)
    going = session.cluster.objects[claim]
    assert await session.flow() == ENDING
    assert not session.vm_there
    session.cluster.machines_stop()
    session.cluster.objects[claim] = going

    assert await session.ends_once(by_a_person=False) == ENDED
    assert session.cluster.objects[claim] is going


async def _deleted_and_its_disk_goes(db, monkeypatch):
    """Its End is done, its Delete begins in a moment, and Kubernetes still deletes the
    disk. Returns that too."""
    session = await _held(db, monkeypatch, "says_no")
    disk = [("datavolumes", session.claim), ("pvc", session.claim)]
    going = {key: session.cluster.objects[key] for key in disk}
    assert await session.flow() == ENDING
    session.cluster.machines_stop()
    for item in going.values():
        item["metadata"]["deletionTimestamp"] = "2026-12-25T14:00:00Z"
    session.cluster.objects |= going
    assert await session.ends_once(by_a_person=False) == ENDED
    return session, going


@pytest.mark.asyncio
async def test_no_resume_before_the_disk_of_a_deleted_session_is_gone(db, monkeypatch):
    """A Resume before that Delete wins, but nothing holds back the next VM, and it
    would come up on a disk that goes."""
    session, going = await _deleted_and_its_disk_goes(db, monkeypatch)
    resume = controls.thread_resume_operations(main.app.state.resources)

    async def resumes():
        thread = await db.get_thread(session.owner)
        return await resume.resume_thread(session.owner, {}, dict(thread))

    for controller in ("answers", "is_silent"):
        with monkeypatch.context() as patched, pytest.raises(HTTPException) as answer:
            if controller == "is_silent":
                nothing = AsyncMock(return_value=None)
                patched.setattr(session.provisioner, "_query_http", nothing)
            await resumes()
        assert (answer.value.status_code, answer.value.detail["code"]) == (
            409,
            "session_disk_being_deleted",
        )
        assert (await db.get_thread(session.owner))["status"] == "ended"

    for key in going:
        del session.cluster.objects[key]
    await resumes()
    assert (await db.get_thread(session.owner))["status"] != "ended"
    await session.gets_a_vm()
    assert session.vm_there and session.disk_uid not in (
        None,
        going["pvc", session.claim]["metadata"]["uid"],
    )


@pytest.mark.asyncio
async def test_a_delete_names_a_disk_that_never_goes(db, monkeypatch, caplog):
    """Something holds it. Only an operator can help, and nothing else names it."""
    session, going = await _deleted_and_its_disk_goes(db, monkeypatch)
    # A finalizer: also with nothing left of the machine it stays.
    monkeypatch.setattr(session.cluster, "machines_stop", lambda: None)

    async def named():
        await session.detector_passes(2)
        assert await db.get_thread(session.owner) is not None
        said = await session.said_now(caplog)
        return [line for line in said if session.claim in line]

    # Every disk takes a moment.
    await session.time_passes()
    assert await named() == []
    await session.writes_into("disk_goes", since=time.time() - SETTLE_S - 1)
    (line,) = await named()
    assert going["pvc", session.claim]["metadata"]["uid"] in line
    assert await named() == []

    for key in going:
        del session.cluster.objects[key]
    await session.detector_passes(2)
    assert await db.get_thread(session.owner) is None


# --- a VM that is silent, or gone (F80) --------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("store", [True, False])
async def test_a_silent_vm_holds_the_end(db, monkeypatch, caplog, store):
    """It is up, and nobody has ever reached it."""
    session = await _held(db, monkeypatch, "silent")
    if not store:
        session.has_a_store(None)
    vm = await session.record()

    for _ in range(3):
        await session.the_pause_is_over()
        await session.detector_passes()
        assert session.vm_there and session.disk_uid == vm["rootdisk_pvc_uid"]
        assert (await db.get_thread(session.owner))["status"] != "ended"

    said = [x for x in await session.said_now(caplog) if "nobody has reached" in x]
    assert len(said) == 1 and f"agent-vm-{session.owner}" in said[0]
    assert session.store is None or session.store.saves == []
    with pytest.raises(HTTPException) as answer:
        await session.flow(permanent=False)
    assert f"agent-vm-{session.owner}" in answer.value.detail["message"]


@pytest.mark.asyncio
@pytest.mark.parametrize("who", ["person", "detector"])
async def test_a_used_vm_that_is_silent_does_not_hold_an_end_without_a_store(
    db, monkeypatch, caplog, who
):
    """Nothing can ever be saved, so it is stopped from outside, once its guest was
    silent for some minutes: its node may be back in a moment. The End is done when
    that node has said that nothing of it runs."""
    session = await _ending(db, monkeypatch)
    vm = await session.record()
    session.has_a_store(None)
    session.the_guest(answers=False)
    caplog.clear()

    for _ in range(3):
        assert await session.ends_once() == STILL_GOING
        assert session.vm_there and session.disk_uid == vm["rootdisk_pvc_uid"]
    if who == "person":
        await session.ends_at_last(6)
    else:
        await session.time_passes()
        await session.detector_passes(5)
        assert (await db.get_thread(session.owner))["status"] == "ended"
        assert await session.open_clean_ups() == []

    (line,) = await session.said_now(caplog)
    assert "no snapshot store" in line


@pytest.mark.asyncio
@pytest.mark.parametrize("who", ["person", "server"])
async def test_a_guest_that_is_silent_after_its_save_does_not_hold_the_end(
    db, monkeypatch, who
):
    """Its files are in the store, whoever ended the Session."""
    session = await _ending(db, monkeypatch)
    saves = session.store.capture_vm_snapshot

    async def falls_silent(**kwargs):
        saved = await saves(**kwargs)
        session.the_guest(answers=False)
        return saved

    monkeypatch.setattr(session.store, "capture_vm_snapshot", falls_silent)
    assert await session.ends_once(by_a_person=who == "person") == STILL_GOING
    # Noted before the delete, so nobody takes the disk for one that was kept.
    assert not session.vm_there
    assert await session.provisioner.rootdisk_went_with_vm("thread", session.owner)
    await session.time_passes()
    await session.detector_passes(4)

    assert (await db.get_thread(session.owner))["status"] == "ended"
    assert not session.vm_there and session.disk_uid is None
    assert len(session.store.saves) == 1 and session.store.deleted == []


@pytest.mark.asyncio
@pytest.mark.parametrize("silence", ["over", "with_a_gap", "refuses"])
async def test_a_guest_that_is_silent_for_a_moment_costs_nobody_a_disk(
    db, monkeypatch, silence
):
    session = await _ending(db, monkeypatch)
    vm = await session.record()
    session.has_a_store(None)
    session.the_guest(answers=False)
    assert await session.ends_once() == STILL_GOING

    if silence == "over":
        session.the_guest(answers=True)
        await session.time_passes()
        await session.ends_at_last()
        return
    await session.time_passes()
    if silence == "refuses":
        # It answers, and its processes do not stop. So it is no silent one.
        Default.the_guest(session, answers=False)
    else:
        # Nobody has looked for longer than the gap: it may have answered meanwhile.
        await session.writes_into("silent", last=time.time() - 200)
    assert await session.ends_once() == STILL_GOING
    # From now on it is silent again, and that counts from its last answer.
    session.the_guest(answers=False)
    assert await session.ends_once() == STILL_GOING
    assert session.vm_there and session.disk_uid == vm["rootdisk_pvc_uid"]


@pytest.mark.asyncio
@pytest.mark.parametrize("then", ["end", "delete"])
async def test_only_a_person_gives_the_files_of_a_silent_vm_up(
    db, monkeypatch, caplog, then
):
    """An End that the server began, or that an older server has left open. It waits
    for the guest, and a person can still end the Session, or delete it."""
    session = await _ending(db, monkeypatch)
    vm = await session.record()
    session.has_a_store(None)
    session.the_guest(answers=False)
    caplog.clear()

    assert await session.ends_once(by_a_person=False) == STILL_GOING
    await session.time_passes()
    await session.detector_passes(4)
    assert session.vm_there and session.disk_uid == vm["rootdisk_pvc_uid"]
    held = await db.get_thread(session.owner)
    assert held["status"] != "ended"
    # Everybody is told that it stays, and why. The log once.
    assert "end the session again" in why_it_is_held(held)
    assert [r.levelname for r in caplog.records if "retryable" in r.message] == []
    (line,) = await session.said_now(caplog)
    assert f"agent-vm-{session.owner}" in line and "stays" in line

    if then == "delete":
        assert await session.flow() == ENDING
        # The machine is still there; it is gone; it was gone for long enough. The
        # Delete does not wait once more after that.
        await session.detector_passes(3)
        assert await db.get_thread(session.owner) is None
        return
    # The detector may hold the lock just when the person asks.
    async with db.thread_advisory_lock(session.owner) as held:
        assert held
        assert (await session.ends_once())["status"] == "ending"
    assert "6 minutes" in why_it_is_held(await db.get_thread(session.owner))
    assert session.vm_there
    await session.detector_passes()
    assert session.vm_there
    await session.detector_passes(4)
    assert (await db.get_thread(session.owner))["status"] == "ended"
    assert not session.vm_there and session.disk_uid is None


@pytest.mark.asyncio
@pytest.mark.parametrize("store", ["fails", "is_down"])
async def test_a_used_vm_that_is_silent_holds_the_end_with_a_store(
    db, monkeypatch, store
):
    """Also with one that does not answer at all: it is configured."""
    session = await _ending(db, monkeypatch)
    vm = await session.record()
    session.the_guest(answers=False)
    session.store.works = False
    if store == "is_down":
        session.store.is_available, session.store.needs_reprobe = False, True

    for _ in range(3):
        assert await session.ends_once() == STILL_GOING
        await session.time_passes()
        await session.the_pause_is_over()
    await session.is_held(vm)


@pytest.mark.asyncio
@pytest.mark.parametrize("who", ["person", "detector"])
@pytest.mark.parametrize("when", ["before", "while_held"])
async def test_an_end_whose_vm_is_gone_finishes_and_says_what_was_lost(
    db, monkeypatch, caplog, who, when
):
    if when == "while_held":
        session = await _held(db, monkeypatch, "silent")
    else:
        session = await _ending(db, monkeypatch, await _second_vm(db, monkeypatch))
    caplog.clear()
    session.cluster.operator_deletes_vm(session.owner)

    if who == "person":
        await session.ends_at_last()
    else:
        await session.ends_once()
        await session.time_passes()
        await session.detector_passes(4)
        assert (await db.get_thread(session.owner))["status"] == "ended"

    (line,) = [x for x in await session.said_now(caplog) if "agent-vm-" in x]
    assert "gone" in line and session.owner in line
    assert (await session.record())["rootdisk"] is None


@pytest.mark.asyncio
@pytest.mark.parametrize("by_hand", [False, True])
@pytest.mark.parametrize("before", ["live", "held"])
async def test_an_account_does_not_wait_for_a_silent_vm(
    db, monkeypatch, before, by_hand
):
    """Its End comes first, and nobody can answer there. Nothing is saved for it."""
    if before == "held":
        session = await _held(db, monkeypatch, "silent")
    else:
        session = await _ending(db, monkeypatch, await _second_vm(db, monkeypatch))
    if by_hand:
        session.cluster.operator_deletes_vm(session.owner)
    saves = len(session.store.saves)

    for _ in range(8):
        await session.ends_once(ahead_of_permanent_delete=True)
        await session.time_passes()
        if (await db.get_thread(session.owner))["status"] == "ended":
            break
    assert (await db.get_thread(session.owner))["status"] == "ended"
    await session.goes_with_its_account()

    assert len(session.store.saves) == saves


# --- somebody's files under its VM -------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("guest", ["silent", "answers"])
async def test_an_end_over_somebodys_files_is_refused(db, monkeypatch, caplog, guest):
    session = await _ending(
        db, monkeypatch, await _on_the_files(db, monkeypatch, guest)
    )
    caplog.clear()

    for _ in range(2):
        message = await session.refused(*NEEDS_HELP, permanent=False)
        assert message == VM_TAKES_DISK_ALONG_MESSAGE
    (line,) = await session.said_now(caplog)
    assert session.claim in line and session.disk_uid in line and "ended" in line

    session.cluster.operator_deletes_vm(session.owner)
    await session.ends_at_last()


@pytest.mark.asyncio
@pytest.mark.parametrize("given_up", [False, True])
async def test_files_that_come_after_begin_are_not_taken(
    db, monkeypatch, caplog, given_up
):
    """The first look found nothing, and the runtime is stopped already. Also a person
    who has given up the Session's files has not given up these."""
    session = await _ending(
        db, monkeypatch, await _on_the_files(db, monkeypatch, "answers")
    )
    files = session.disk_uid
    with monkeypatch.context() as once:
        once.setattr(
            "orchestrator.services.thread_retirement.wait_for_the_vm_of_a_found_disk",
            AsyncMock(),
        )
        for _ in range(2):
            with pytest.raises(HTTPException) as answer:
                await session.flow(
                    permanent=False, **{"ahead_of_permanent_delete": given_up}
                )
            assert answer.value.detail["message"] == VM_TAKES_DISK_ALONG_MESSAGE
    await session.detector_passes(2)

    assert session.disk_uid == files and session.vm_there
    assert await session.open_clean_ups() == []
    assert await session.refused(*NEEDS_HELP) == VM_TAKES_DISK_ALONG_MESSAGE
