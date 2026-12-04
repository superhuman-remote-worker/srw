"""A workspace too large to be saved is not released, and a release that
cannot finish is reported to the operator.

A capture that aborts at the snapshot size limit would fail only after the
release's point of no return, when the Session's processes are stopped. So a
fresh release measures what the capture would archive before anything is
written and leaves a Session that does not fit warm; and a release past its
mark that keeps not finishing gets one operator WARNING, then one an hour.

The protocol, the release and the database run their production code; the
snapshot store (with its measurement) and the SSH-bearing stages are the
fakes of ``test_stateless_idle_release_real_postgres``. Nothing here runs a
quiesce or sends a command to a Pod.
"""

import logging
from unittest.mock import AsyncMock

import pytest

from orchestrator.services import container_idle_release as release_module
from orchestrator.services.container_idle_release import (
    ContainerIdleReleaseService,
    ReleaseOutcome,
)
from orchestrator.services.thread_retirement import ThreadRetirementOperations
from tests import test_stateless_idle_release_protocol_real_postgres as idle_protocol
from tests import test_stateless_idle_release_real_postgres as idle
from tests import test_stateless_workspace_continuation_real_postgres as continuation

actor = idle.actor
database = idle.database
postgres_url = idle.postgres_url
metadata = idle.metadata

GIB = 1024 * 1024 * 1024


async def measured_case(database, actor, monkeypatch, *sizes):
    """An idle Session whose snapshot store measures the given sizes in turn
    (None: the measurement failed); the limit is 1 GiB."""
    monkeypatch.setenv("SNAPSHOT_MAX_SIZE_GB", "1")
    case = await idle.idle_case(database, actor, monkeypatch)
    case.release_snapshots.measure_strict_home_bytes = AsyncMock(side_effect=sizes)
    return case


def restarted(case):
    """The same release service after a restart: nothing in memory."""
    return ContainerIdleReleaseService(
        db=case.service._db,
        provisioner=case.provisioner,
        snapshot_service=case.release_snapshots,
        suspension=case.suspension,
        session_retirement=lambda: ThreadRetirementOperations(case.dependencies),
    )


def too_large_warnings(caplog):
    return [
        record
        for record in caplog.records
        if record.levelno == logging.WARNING
        and "home folder measures" in record.getMessage()
    ]


@pytest.mark.asyncio
async def test_a_session_whose_home_does_not_fit_is_not_released_and_nothing_is_written(
    database, actor, monkeypatch, caplog
):
    case = await measured_case(database, actor, monkeypatch, 2 * GIB)
    begun = idle_protocol.watch_begin(database, monkeypatch)
    before = await idle_protocol.rows(database, case)

    with caplog.at_level(logging.INFO, logger=release_module.__name__):
        outcome = await case.service.release_session(case.thread_id)

    assert outcome == ReleaseOutcome("skipped", "too_large")
    # No Begin and no write: the thread and queue rows are byte-equal.
    assert begun == []
    assert await idle_protocol.rows(database, case) == before
    # The Pod and its processes are untouched.
    assert case.process_stage == []
    assert case.pod_deletes == []
    assert case.cluster.objects["pod"].metadata.uid == case.pod_uid
    case.release_snapshots.capture_vm_snapshot.assert_not_awaited()
    # Measured over the capture's channel to the attested Pod.
    measure = case.release_snapshots.measure_strict_home_bytes
    measure.assert_awaited_once()
    assert measure.await_args.args[0] == case.pod_ip
    assert measure.await_args.kwargs == {
        "expected_host_key_fingerprint": continuation.FINGERPRINT
    }
    (warning,) = too_large_warnings(caplog)
    text = warning.getMessage()
    assert case.thread_id in text
    assert str(2 * GIB) in text and str(GIB) in text
    assert "s3.snapshotMaxSizeGb" in text


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [None, RuntimeError("du failed")])
async def test_a_home_that_cannot_be_measured_is_released_as_before(
    database, actor, monkeypatch, failure
):
    case = await measured_case(database, actor, monkeypatch, failure)

    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "released", "ok"
    )

    case.release_snapshots.measure_strict_home_bytes.assert_awaited_once()
    assert case.pod_deletes == [case.pod_uid]
    assert (await database.get_thread(case.thread_id))["status"] == "suspended"


@pytest.mark.asyncio
async def test_a_home_that_fits_is_released(database, actor, monkeypatch):
    case = await measured_case(database, actor, monkeypatch, GIB)

    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "released", "ok"
    )
    assert case.pod_deletes == [case.pod_uid]


@pytest.mark.asyncio
async def test_a_session_that_was_too_large_is_measured_again_only_after_new_activity(
    database, actor, monkeypatch, caplog
):
    case = await measured_case(database, actor, monkeypatch, 2 * GIB, 2 * GIB, GIB // 2)
    measure = case.release_snapshots.measure_strict_home_bytes

    with caplog.at_level(logging.INFO, logger=release_module.__name__):
        first = await case.service.release_session(case.thread_id)
        again = await case.service.release_session(case.thread_id)

    assert first == again == ReleaseOutcome("skipped", "too_large")
    # The second pass of the same idle period did not measure again, and
    # did not warn again.
    assert measure.await_count == 1
    assert len(too_large_warnings(caplog)) == 1
    # After a restart the Session is measured once more.
    assert await restarted(case).release_session(case.thread_id) == ReleaseOutcome(
        "skipped", "too_large"
    )
    assert measure.await_count == 2

    # A turn ran and the Session waits again (a new idle period), long enough.
    await database.execute(
        "UPDATE threads SET awaiting_user_since = now() - interval '2 hours' "
        "WHERE id = $1::uuid",
        case.thread_id,
    )

    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "released", "ok"
    )
    assert measure.await_count == 3


@pytest.mark.asyncio
async def test_a_release_in_flight_is_not_measured(database, actor, monkeypatch):
    case = await measured_case(database, actor, monkeypatch, 2 * GIB)
    case.release_snapshots.capture_answers = [False]
    # Begun before the limit was reached by this check (here: by the
    # protocol directly), the release is retried and never measured.
    case.release_snapshots.measure_strict_home_bytes = AsyncMock(
        side_effect=AssertionError("a release in flight is not measured")
    )
    await idle_protocol.begin_idle(database, case)

    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "abandoned", "capture_failed"
    )
    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "released", "ok"
    )


def past_mark_warnings(caplog):
    return [
        record.getMessage()
        for record in caplog.records
        if record.levelno == logging.WARNING
        and "past its point of no return" in record.getMessage()
    ]


@pytest.mark.asyncio
async def test_a_release_past_its_mark_that_keeps_failing_warns_once(
    database, actor, monkeypatch, caplog
):
    case = await idle.idle_case(database, actor, monkeypatch)
    wait = 15 * 60
    now = [1000.0]
    case.service._clock = lambda: now[0]
    case.release_snapshots.capture_answers = [False, False]
    raising = []

    async def during_capture():
        if raising:
            raise RuntimeError("the store went away mid-stream")

    case.release_snapshots.during_capture = during_capture

    with caplog.at_level(logging.INFO, logger=release_module.__name__):
        # Pass 1 marks the release and fails its capture: just begun.
        assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
            "abandoned", "capture_failed"
        )
        assert past_mark_warnings(caplog) == []
        # Pass 2, longer than the wait later: one WARNING.
        now[0] += wait + 1
        assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
            "abandoned", "capture_failed"
        )
        # Pass 3, an unexpected exception after the mark, minutes later: no
        # second WARNING within the hour.
        raising.append(True)
        now[0] += 300
        outcome = await case.service.release_session(case.thread_id)
        assert outcome == ReleaseOutcome("skipped", "error_RuntimeError")
        assert len(past_mark_warnings(caplog)) == 1
        # Pass 4, an hour after the first WARNING: reported again, with the
        # exception's type as its last reason.
        now[0] += 3600
        assert await case.service.release_session(case.thread_id) == outcome

    first, second = past_mark_warnings(caplog)
    assert case.thread_id in first
    assert "15 minutes" in first
    assert "last reason: capture_failed" in first
    assert "its messages wait until the release finishes" in first
    assert "a permanent Delete with force ends it" in first
    assert "last reason: error_RuntimeError" in second
    # The person's state is what it was: asleep in the Cockpit, the release
    # still pending past its mark.
    thread = await database.get_thread(case.thread_id)
    assert thread["status"] == "suspended"
    assert metadata(thread)["_stateless_claim_retirement"]["process_stage_started"]

    # It finishes: nothing more is reported.
    raising.clear()
    caplog.clear()
    now[0] += 7200
    with caplog.at_level(logging.INFO, logger=release_module.__name__):
        assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
            "released", "ok"
        )
    assert past_mark_warnings(caplog) == []
    assert len(case.service._past_mark) == 0
