"""A Session's idle release that keeps failing after its point of no return is
held, and no release is begun while the snapshot store refuses writes.

After its mark a release cannot be given back: the Session's processes are
stopped and the database refuses to make its workspace alive again. Each pass
that fails there is counted on the release's record; at the bound the release
is held: the sweeper offers it once per wait period instead of every minute,
one WARNING names it, and the public Session shows it as needing attention. It
finishes by itself once a try works. Before the mark the store must answer a
read and accept a write; otherwise no release passes its mark and the Session
stays awake.

The protocol, the release, the due list and the database run their production
code; the snapshot store and the SSH-bearing stages are the fakes of
``test_stateless_idle_release_real_postgres``. Nothing here runs a quiesce or
sends a command to a Pod.
"""

import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from orchestrator.services import container_idle_release as release_module
from orchestrator.services import session_attention
from orchestrator.services import stateless_session_retirement as protocol
from orchestrator.services.container_idle_release import (
    ContainerIdleReleaseService,
    ReleaseOutcome,
)
from orchestrator.services.snapshot_service import SnapshotStoreUnreachable
from orchestrator.services.thread_projection import redact_thread_metadata
from orchestrator.services.thread_retirement import ThreadRetirementOperations
from tests import test_stateless_idle_release_fit_real_postgres as fit
from tests import test_stateless_idle_release_protocol_real_postgres as idle_protocol
from tests import test_stateless_idle_release_real_postgres as idle
from tests.test_container_idle_release_real_postgres import quiesce  # noqa: F401

actor = idle.actor
database = idle.database
postgres_url = idle.postgres_url
metadata = idle.metadata

# The wait period the due list and the release read (the default 15 minutes).
WAIT_SECONDS = 15 * 60

HELD_TEXT = (
    "Idle release of Session {} has failed {} times after its point of no "
    "return (last reason: {}). It is now tried only once per wait period "
    "instead of every minute, and finishes by itself once a try works. Until "
    "then its Pod keeps its files with its processes stopped, and its messages "
    "wait. Fix the cause, or delete the Session permanently with force."
)
STORE_DOWN_TEXT = (
    "The snapshot store does not answer or does not accept writes ({}). Idle "
    "release of Sessions is paused: their workspaces stay awake and are "
    "released once the store answers again."
)
STORE_BACK_TEXT = "The snapshot store answers again; idle release of Sessions goes on."


async def bound_case(database, actor, monkeypatch, *, max_failures=None):
    """An idle Session and its release; its store answers reads and accepts
    writes. ``max_failures``: the bound past the mark (default: the setting's
    default)."""
    if max_failures is None:
        monkeypatch.delenv("CONTAINER_IDLE_RELEASE_MAX_FAILURES", raising=False)
    else:
        monkeypatch.setenv("CONTAINER_IDLE_RELEASE_MAX_FAILURES", str(max_failures))
    case = await idle.idle_case(database, actor, monkeypatch)
    case.release_snapshots.store_accepts_writes = AsyncMock(return_value=True)
    return case


async def age_last_failure(database, thread_id, seconds):
    """The release's last failure was ``seconds`` ago."""
    await database.execute(
        "UPDATE threads SET metadata = jsonb_set(metadata, "
        "'{idle_release,last_failure_at}', "
        "to_jsonb(now() - make_interval(secs => $2::int)), false) "
        "WHERE id = $1::uuid",
        thread_id,
        seconds,
    )


async def release_record(database, case):
    return metadata(await database.get_thread(case.thread_id))["idle_release"]


def messages(caplog, level, start):
    return [
        record.getMessage()
        for record in caplog.records
        if record.levelno == level
        and record.name == release_module.__name__
        and record.getMessage().startswith(start)
    ]


def held_warnings(caplog):
    return [
        message
        for message in messages(caplog, logging.WARNING, "Idle release of Session ")
        if "after its point of no return" in message
    ]


async def fail_twice(case):
    """Two passes whose capture fails after the mark."""
    for _ in range(2):
        assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
            "abandoned", "capture_failed"
        )


@pytest.mark.asyncio
async def test_failures_past_the_mark_are_counted_durably_across_a_restart(
    database, actor, monkeypatch
):
    case = await bound_case(database, actor, monkeypatch)
    case.release_snapshots.capture_answers = [False, False, False]

    await fail_twice(case)
    assert await fit.restarted(case).release_session(case.thread_id) == (
        ReleaseOutcome("abandoned", "capture_failed")
    )

    record = await release_record(database, case)
    assert record["failed_passes"] == 3
    assert record["last_failure_reason"] == "capture_failed"
    assert isinstance(record["last_failure_at"], str) and record["last_failure_at"]
    assert "attention_at" not in record
    # The record for people is what it was.
    last = metadata(await database.get_thread(case.thread_id))["last_idle_release"]
    assert (last["outcome"], last["reason"]) == ("abandoned", "capture_failed")
    # Not held: the release is still offered on every pass.
    assert case.thread_id in await idle.due(database, limit=10)


@pytest.mark.asyncio
async def test_at_the_bound_the_session_is_held_and_not_offered_on_the_next_pass(
    database, actor, monkeypatch, caplog
):
    case = await bound_case(database, actor, monkeypatch, max_failures=2)
    case.release_snapshots.capture_answers = [False, False]

    with caplog.at_level(logging.INFO, logger=release_module.__name__):
        assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
            "abandoned", "capture_failed"
        )
        assert held_warnings(caplog) == []
        # One failure below the bound: still offered.
        assert case.thread_id in await idle.due(database, limit=10)
        assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
            "abandoned", "capture_failed"
        )

    assert held_warnings(caplog) == [
        HELD_TEXT.format(case.thread_id, 2, "capture_failed")
    ]
    record = await release_record(database, case)
    assert record["failed_passes"] == 2
    assert isinstance(record["attention_at"], str) and record["attention_at"]
    assert record["attention_at"] == record["last_failure_at"]
    assert case.thread_id not in await idle.due(database, limit=10)
    # The Pod keeps its files.
    assert case.pod_deletes == []
    assert case.cluster.objects["pod"].metadata.uid == case.pod_uid
    # A message is kept behind the release; the Session stays asleep.
    token = metadata(await database.get_thread(case.thread_id))[
        "_stateless_claim_retirement"
    ]["terminal_token"]
    answer, scheduled = await idle.send(database, case, "are you there?")
    await idle.assert_kept_behind_the_release(database, case, answer, scheduled, token)
    assert (await database.get_thread(case.thread_id))["status"] == "suspended"
    assert case.thread_id not in await idle.due(database, limit=10)


@pytest.mark.asyncio
async def test_a_held_release_is_tried_again_once_per_wait_period_and_finishes_by_itself(
    database, actor, monkeypatch, caplog
):
    case = await bound_case(database, actor, monkeypatch, max_failures=2)
    case.release_snapshots.capture_answers = [False, False, False]
    await fail_twice(case)
    held_since = (await release_record(database, case))["attention_at"]
    assert len(held_warnings(caplog)) == 1
    assert case.thread_id not in await idle.due(database, limit=10)

    # A wait period after its last failure it is offered again; that try fails.
    await age_last_failure(database, case.thread_id, WAIT_SECONDS + 1)
    assert case.thread_id in await idle.due(database, limit=10)
    caplog.clear()
    with caplog.at_level(logging.INFO, logger=release_module.__name__):
        assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
            "abandoned", "capture_failed"
        )
    record = await release_record(database, case)
    assert record["failed_passes"] == 3
    assert record["attention_at"] == held_since
    assert held_warnings(caplog) == []
    assert case.thread_id not in await idle.due(database, limit=10)

    # The next try works: the release finishes by itself, and the hold goes
    # with its record.
    await age_last_failure(database, case.thread_id, WAIT_SECONDS + 1)
    assert case.thread_id in await idle.due(database, limit=10)
    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "released", "ok"
    )

    thread = await database.get_thread(case.thread_id)
    state = metadata(thread)
    assert state["last_idle_release"]["outcome"] == "released"
    assert "idle_release" not in state
    assert case.pod_deletes == [case.pod_uid]
    # The hold went with its record: the Session is asleep, no longer held.
    lifecycle = redact_thread_metadata(thread)["container_lifecycle"]
    assert lifecycle["state"] == "suspended"
    assert lifecycle["reason_code"] is None
    assert case.thread_id not in await idle.due(database, limit=10)


def residents_of_any_session(monkeypatch):
    """Each case's resident stage reads its own Session, and the last case
    built replaced the others'. This one serves any Session."""

    async def residents(thread, *, terminal_token, **_):
        return protocol.ResidentRetirementProof(
            authority=protocol.resolve_shell_retirement_authority(
                thread, terminal_token=terminal_token
            )
        )

    monkeypatch.setattr(protocol, "retire_stateless_workspace_residents", residents)


async def idle_release_pass(cases, *, database, offers, in_flight):
    """One pass of the sweeper's idle-release step: its production due list
    and limit (``CONTAINER_IDLE_RELEASE_MAX_PER_TICK``); each Session it
    hands over is released by its own case's service. Returns the ids it
    handed over."""
    handed = []

    def submit_session(thread_id):
        handed.append(thread_id)
        return True

    await session_attention._submit_idle_stateless_sessions(
        SimpleNamespace(
            store=database,
            idle_release_service=lambda: SimpleNamespace(submit_session=submit_session),
        ),
        default_attention_minutes=session_attention.ATTENTION_SLEEP_MINUTES,
        offers=offers,
        in_flight=in_flight,
    )
    for thread_id in handed:
        await cases[thread_id].service.release_session(thread_id)
    return handed


def in_flight_lines(caplog):
    return [
        (record.levelno, record.getMessage())
        for record in caplog.records
        if record.name == session_attention.logger.name
        and "in flight" in record.getMessage()
    ]


@pytest.mark.asyncio
async def test_a_held_release_still_counts_against_the_limit_and_no_new_release_begins(
    database, actor, monkeypatch, caplog
):
    """Before the hold, releases stuck past their mark filled the slots and
    no new release was begun. A held release is offered only once per wait
    period, but it still fills its slot: no new release begins beside it."""
    held = await bound_case(database, actor, monkeypatch, max_failures=2)
    held.release_snapshots.capture_answers = [False, False, False]
    await fail_twice(held)
    assert "attention_at" in await release_record(database, held)
    waiting = await bound_case(database, actor, monkeypatch, max_failures=2)
    residents_of_any_session(monkeypatch)
    cases = {held.thread_id: held, waiting.thread_id: waiting}
    offers = session_attention.IdleReleaseOffers()
    in_flight = session_attention._ReleasesInFlightWatch()
    one_pass = dict(database=database, offers=offers, in_flight=in_flight)
    monkeypatch.setenv("CONTAINER_IDLE_RELEASE_MAX_PER_TICK", "1")
    # The other Session is idle and due for a new release.
    assert waiting.thread_id in await idle.due(database, limit=10)

    async def assert_no_release_begun(case):
        thread = await database.get_thread(case.thread_id)
        assert thread["status"] == "awaiting_user"
        idle.assert_no_pending_release(metadata(thread))
        assert "last_idle_release" not in metadata(thread)
        assert case.pod_deletes == []
        assert case.cluster.objects["pod"].metadata.uid == case.pod_uid

    caplog.set_level(logging.INFO, logger=session_attention.logger.name)
    # Within the held release's wait period it is not offered, and it keeps
    # the one slot: no new release begins.
    for _ in range(2):
        assert await idle_release_pass(cases, **one_pass) == []
    await assert_no_release_begun(waiting)
    assert (await release_record(database, held))["failed_passes"] == 2
    # The held release fills the limit for two passes: said once, by id.
    assert in_flight_lines(caplog) == [
        (
            logging.WARNING,
            "idle release: the same 1 idle releases in flight have filled the "
            "limit for two passes and are not finishing; no new release is "
            f"begun until one does: {held.thread_id}",
        )
    ]

    # A wait period after its last failure the held release is offered, and
    # only it: it fills the limit. That try fails again.
    await age_last_failure(database, held.thread_id, WAIT_SECONDS + 1)
    assert await idle_release_pass(cases, **one_pass) == [held.thread_id]
    assert (await release_record(database, held))["failed_passes"] == 3
    await assert_no_release_begun(waiting)
    assert await idle_release_pass(cases, **one_pass) == []
    await assert_no_release_begun(waiting)

    # With a limit of 2 the held release leaves one slot: the other Session
    # is offered, and its release begins.
    monkeypatch.setenv("CONTAINER_IDLE_RELEASE_MAX_PER_TICK", "2")
    assert await idle_release_pass(cases, **one_pass) == [waiting.thread_id]
    assert waiting.pod_deletes == [waiting.pod_uid]
    assert (await database.get_thread(waiting.thread_id))["status"] == "suspended"
    assert in_flight_lines(caplog)[1:] == [
        (
            logging.INFO,
            "idle release: the idle releases in flight no longer fill the limit; "
            "new releases are begun again",
        )
    ]


@pytest.mark.asyncio
async def test_a_pending_release_without_its_record_is_still_offered(
    database, actor, monkeypatch
):
    """The hold is read from the release's record; a pending release whose
    record is missing is not held, and is offered on every pass as before."""
    case = await bound_case(database, actor, monkeypatch)
    assert (await idle_protocol.begin_idle(database, case))["state"] == "closed"
    await database.execute(
        "UPDATE threads SET metadata = metadata - 'idle_release' WHERE id = $1::uuid",
        case.thread_id,
    )

    assert await idle.due(database, limit=10) == [case.thread_id]


@pytest.mark.asyncio
async def test_failures_before_the_mark_are_not_counted(database, actor, monkeypatch):
    case = await bound_case(database, actor, monkeypatch, max_failures=1)
    case.release_snapshots.get_manifest.side_effect = SnapshotStoreUnreachable("down")
    count = AsyncMock(wraps=database.count_stateless_thread_idle_release_failure)
    monkeypatch.setattr(database, "count_stateless_thread_idle_release_failure", count)

    for _ in range(2):
        assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
            "skipped", "store_unreachable"
        )

    thread = await database.get_thread(case.thread_id)
    assert thread["status"] == "awaiting_user"
    state = metadata(thread)
    idle.assert_no_pending_release(state)
    last = state["last_idle_release"]
    assert (last["outcome"], last["reason"]) == ("cancelled", "store_unreachable")
    # Nothing was counted: the count was never asked, and the release's own
    # record, which would carry it, went with the release.
    count.assert_not_awaited()
    assert "idle_release" not in state
    assert redact_thread_metadata(thread)["container_lifecycle"] is None
    assert case.process_stage == []
    # The read did not answer: no write was tried, and nothing asked again.
    case.release_snapshots.store_accepts_writes.assert_not_awaited()
    assert case.release_snapshots.get_manifest.await_count == 2


class _CurrentSession:
    """Hands every attribute through to the current Session's own object: one
    release service serves two Sessions, each with its own fake cluster."""

    def __init__(self, objects, current):
        self._objects = objects
        self._current = current

    def __getattr__(self, name):
        return getattr(self._objects[self._current[0]], name)


async def sweeper_pass(database, service, current):
    """One sweeper pass: the due list the sweeper reads, each Session handed
    to the release in its order. Returns each Session's outcome."""
    outcomes = {}
    for thread_id in await idle.due(database, limit=10):
        current[0] = thread_id
        outcomes[thread_id] = await service.release_session(thread_id)
    return outcomes


@pytest.mark.asyncio
async def test_a_store_that_reads_but_refuses_writes_means_no_release(
    database, actor, monkeypatch, caplog
):
    first = await bound_case(database, actor, monkeypatch)
    second = await bound_case(database, actor, monkeypatch)
    cases = {case.thread_id: case for case in (first, second)}
    store = first.release_snapshots
    for case in cases.values():
        case.release_snapshots = store
        case.provisioner._snapshot_service = store

    # Each case's resident stage reads its own Session; the second one's
    # replaced the first's. This one serves either Session.
    async def residents(thread, *, terminal_token, **_):
        return protocol.ResidentRetirementProof(
            authority=protocol.resolve_shell_retirement_authority(
                thread, terminal_token=terminal_token
            )
        )

    monkeypatch.setattr(protocol, "retire_stateless_workspace_residents", residents)
    current = [first.thread_id]
    service = ContainerIdleReleaseService(
        db=database,
        provisioner=_CurrentSession(
            {thread_id: case.provisioner for thread_id, case in cases.items()},
            current,
        ),
        snapshot_service=store,
        suspension=_CurrentSession(
            {thread_id: case.suspension for thread_id, case in cases.items()},
            current,
        ),
        session_retirement=lambda: ThreadRetirementOperations(
            cases[current[0]].dependencies
        ),
    )
    # The manifest read answers; the write is refused.
    store.store_accepts_writes.return_value = False

    with caplog.at_level(logging.DEBUG, logger=release_module.__name__):
        for _ in range(3):
            outcomes = await sweeper_pass(database, service, current)
            assert outcomes == {
                thread_id: ReleaseOutcome("skipped", "store_unreachable")
                for thread_id in cases
            }

    for case in cases.values():
        thread = await database.get_thread(case.thread_id)
        assert thread["status"] == "awaiting_user"
        state = metadata(thread)
        idle.assert_no_pending_release(state)
        assert state["workspace_container"]["status"] == "ready"
        last = state["last_idle_release"]
        assert (last["outcome"], last["reason"]) == ("cancelled", "store_unreachable")
        assert case.pod_deletes == []
    store.capture_vm_snapshot.assert_not_awaited()
    # Asked once per Session on every pass.
    assert store.store_accepts_writes.await_count == 6
    # Once per outage: one WARNING, then DEBUG.
    assert messages(caplog, logging.WARNING, "The snapshot store") == [
        STORE_DOWN_TEXT.format("write refused")
    ]
    assert (
        messages(caplog, logging.DEBUG, "The snapshot store")
        == [STORE_DOWN_TEXT.format("write refused")] * 5
    )
    assert not [
        record
        for record in caplog.records
        if "Snapshot store did not answer" in record.getMessage()
    ]

    # The store accepts writes again: said once, and the next pass releases.
    store.store_accepts_writes.return_value = True
    caplog.clear()
    with caplog.at_level(logging.INFO, logger=release_module.__name__):
        outcomes = await sweeper_pass(database, service, current)

    assert outcomes == {
        thread_id: ReleaseOutcome("released", "ok") for thread_id in cases
    }
    assert messages(caplog, logging.INFO, "The snapshot store") == [STORE_BACK_TEXT]
    assert messages(caplog, logging.WARNING, "The snapshot store") == []
    for case in cases.values():
        assert case.pod_deletes == [case.pod_uid]
        assert (await database.get_thread(case.thread_id))["status"] == "suspended"


@pytest.mark.asyncio
async def test_a_failure_past_the_mark_with_the_store_down_is_recorded_as_store_unreachable(
    database, actor, monkeypatch, caplog
):
    case = await bound_case(database, actor, monkeypatch, max_failures=2)
    case.release_snapshots.capture_answers = [False, False, False]
    writes = case.release_snapshots.store_accepts_writes

    async def the_store_fails():
        writes.return_value = False

    # The store accepts the probe before the mark and fails during the capture.
    case.release_snapshots.during_capture = the_store_fails

    with caplog.at_level(logging.INFO, logger=release_module.__name__):
        await fail_twice(case)

    record = await release_record(database, case)
    assert record["failed_passes"] == 2
    assert record["last_failure_reason"] == "store_unreachable"
    # The outcome recorded for people keeps the pass's own reason.
    last = metadata(await database.get_thread(case.thread_id))["last_idle_release"]
    assert last["reason"] == "capture_failed"
    assert held_warnings(caplog) == [
        HELD_TEXT.format(case.thread_id, 2, "store_unreachable")
    ]
    thread = await database.get_thread(case.thread_id)
    lifecycle = redact_thread_metadata(thread)["container_lifecycle"]
    assert lifecycle == {
        "state": "release_held",
        "since": record["attention_at"],
        "reason_code": "store_unreachable",
        "idle_expires_at": None,
        "next_retry_at": None,
    }

    # The store answers again; the capture still fails.
    case.release_snapshots.during_capture = None
    writes.return_value = True
    await age_last_failure(database, case.thread_id, WAIT_SECONDS + 1)
    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "abandoned", "capture_failed"
    )

    record = await release_record(database, case)
    assert record["last_failure_reason"] == "capture_failed"
    thread = await database.get_thread(case.thread_id)
    assert redact_thread_metadata(thread)["container_lifecycle"]["reason_code"] == (
        "release_failed"
    )


@pytest.mark.asyncio
async def test_a_pass_that_raises_past_the_mark_is_counted(
    database, actor, monkeypatch, caplog
):
    case = await bound_case(database, actor, monkeypatch)
    token = (await idle_protocol.begin_idle(database, case))["terminal_token"]
    await idle_protocol.stop_processes(database, case, token)
    raising = AsyncMock(side_effect=RuntimeError("boom"))
    monkeypatch.setattr(case.service, "_release_session", raising)

    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "skipped", "error_RuntimeError"
    )

    record = await release_record(database, case)
    assert record["failed_passes"] == 1
    assert record["last_failure_reason"] == "error_RuntimeError"

    # Before its mark the same error is not counted.
    before_mark = await bound_case(database, actor, monkeypatch)
    assert (await idle_protocol.begin_idle(database, before_mark))["state"] == "closed"
    monkeypatch.setattr(before_mark.service, "_release_session", raising)

    assert await before_mark.service.release_session(
        before_mark.thread_id
    ) == ReleaseOutcome("skipped", "error_RuntimeError")

    record = await release_record(database, before_mark)
    assert "failed_passes" not in record
    assert "last_failure_reason" not in record

    # The count cannot be written: the outcome is the same, nothing is raised.
    monkeypatch.setattr(
        database,
        "count_stateless_thread_idle_release_failure",
        AsyncMock(side_effect=RuntimeError("the database went away")),
    )
    with caplog.at_level(logging.DEBUG, logger=release_module.__name__):
        assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
            "skipped", "error_RuntimeError"
        )
    assert (await release_record(database, case))["failed_passes"] == 1
    assert any(
        record.levelno == logging.DEBUG
        and record.getMessage()
        == f"Idle release of Session {case.thread_id}: the failed pass was not "
        "counted (RuntimeError)"
        for record in caplog.records
    )


@pytest.mark.asyncio
async def test_a_count_past_the_mark_that_cannot_be_written_keeps_the_outcome(
    database, actor, monkeypatch, caplog
):
    """The count of a failed pass past the mark is best effort: a database
    error is one WARNING, the pass keeps its own outcome, and it is not
    counted again as a raising pass."""
    case = await bound_case(database, actor, monkeypatch)
    case.release_snapshots.capture_answers = [False]
    count = AsyncMock(side_effect=RuntimeError("the database went away"))
    monkeypatch.setattr(database, "count_stateless_thread_idle_release_failure", count)

    with caplog.at_level(logging.WARNING, logger=release_module.__name__):
        assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
            "abandoned", "capture_failed"
        )

    count.assert_awaited_once()
    assert messages(
        caplog, logging.WARNING, f"Idle release of Session {case.thread_id}: "
    ) == [
        f"Idle release of Session {case.thread_id}: the failed pass was not "
        "counted (RuntimeError)"
    ]
    last = metadata(await database.get_thread(case.thread_id))["last_idle_release"]
    assert (last["outcome"], last["reason"]) == ("abandoned", "capture_failed")


@pytest.mark.asyncio
async def test_a_forced_permanent_delete_still_ends_a_held_session(
    database, actor, monkeypatch
):
    case = await bound_case(database, actor, monkeypatch, max_failures=2)
    case.release_snapshots.capture_answers = [False, False]
    await fail_twice(case)
    assert "attention_at" in await release_record(database, case)
    idle_protocol.with_deletable_snapshots(case)

    assert await idle.end_or_delete(database, case, permanent=True, force=True) == {
        "status": "deleted"
    }

    assert await database.get_thread(case.thread_id) is None
    assert "pod" not in case.cluster.objects
    case.dependencies.snapshot_service.delete_snapshot.assert_awaited_once()
