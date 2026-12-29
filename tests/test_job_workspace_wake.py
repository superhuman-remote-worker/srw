"""One wake for a job's workspace, on a fake store and a fake restore.

The record and release writes are replaced by recorders on the wake module;
their SQL runs in ``tests/test_job_workspace_wake_real_postgres.py``.
"""

from __future__ import annotations

import asyncio
import copy
import logging
import threading
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
import pytest_asyncio

from orchestrator.services import job_workspace_wake as wake_module
from orchestrator.services.job_workspace_restore_record import (
    RESTORE_VOLUME_MISSING,
    RESTORE_VOLUME_REPLACED,
    VOLUME_GONE_MESSAGE,
    VOLUME_REPLACED_MESSAGE,
)
from orchestrator.services.job_workspace_runtime import job_needs_vm
from orchestrator.services.job_workspace_wake import (
    QUIESCE_WINDOW_SECONDS,
    RESTORE_KEY,
    WakeDependencies,
    WakeResult,
    WakeState,
    job_workspace_needs_wake,
    wake_job_workspace,
    workspace_wake_message,
)
from orchestrator.services.workspace_lifecycle import WorkspaceOwner

JOB_ID = "6f1f2a51-58d3-4c55-9a3c-1d6a7c2b9e01"
POD = "0b5a4c1e-4f7e-4e0e-9a51-2c1a3d4e5f60"
OTHER_POD = "9d8c7b6a-5f4e-4d3c-8b2a-1f0e9d8c7b6a"
RELEASE_ID = "4a3b2c1d-0e9f-4a8b-9c7d-6e5f4a3b2c1d"
CHECKSUM = "c" * 64
MARKER = "_snapshot_restore_required"


def workspace(status, *, marker=None, pod=POD, provisioner="k8s"):
    projection = {"status": status, "provisioner": provisioner}
    if pod is not None:
        projection["_runtime_incarnation"] = pod
    if marker is not None:
        projection[MARKER] = marker
    return projection


def release_record(phase, *, pod=POD, checksum=CHECKSUM):
    """A whole release record, as the store writes it."""
    record = {
        "release_id": RELEASE_ID,
        "phase": phase,
        "wait_status": "pending_review",
        "episode_id": str(uuid4()),
        "episode_revision": 1,
        "runtime_incarnation": pod,
        "workspace_generation": str(uuid4()),
        "ssh_host_key_fingerprint": "SHA256:" + "R" * 43,
        "recorded_at": "2026-12-02T01:00:00+00:00",
    }
    if phase in ("verified", "settling", "released"):
        record["snapshot"] = {
            "checksum_sha256": checksum,
            "size_compressed_bytes": 4096,
            "created_at": "2026-12-02T01:00:30+00:00",
        }
    return record


def job(*, status="paused", ws=None, **context):
    full = dict(context)
    if ws is not None:
        full["workspace_container"] = ws
    return {"id": JOB_ID, "status": status, "context": full}


class FakeStore:
    """``get_job`` only; every read is counted and returns a copy."""

    def __init__(self, row):
        self.row = row
        self.reads = 0

    async def get_job(self, job_id):
        self.reads += 1
        if self.row is None or str(self.row["id"]) != str(job_id):
            return None
        return copy.deepcopy(self.row)


def suspension(restore=None):
    return SimpleNamespace(restore=restore or AsyncMock(return_value=True))


@pytest.fixture
def writes(monkeypatch):
    """The store's record and release functions, replaced by recorders."""
    calls = SimpleNamespace(
        finish=AsyncMock(return_value=None),
        abandon=AsyncMock(return_value=True),
        age=AsyncMock(return_value=10 * QUIESCE_WINDOW_SECONDS),
        read_record=AsyncMock(return_value=None),
        reset=AsyncMock(return_value=True),
        attempt=AsyncMock(return_value={}),
    )
    monkeypatch.setattr(wake_module, "finish_idle_release", calls.finish)
    monkeypatch.setattr(wake_module, "abandon_idle_release", calls.abandon)
    monkeypatch.setattr(wake_module, "idle_release_age_seconds", calls.age)
    monkeypatch.setattr(wake_module, "read_restore_record", calls.read_record)
    monkeypatch.setattr(wake_module, "reset_restore_hold", calls.reset)
    monkeypatch.setattr(wake_module, "record_restore_attempt", calls.attempt)
    return calls


@pytest_asyncio.fixture(autouse=True)
async def no_restore_outlives_its_test():
    yield
    left = list(wake_module._restore_tasks.values())
    for task in left:
        task.cancel()
    await asyncio.gather(*left, return_exceptions=True)
    wake_module._restore_tasks.clear()


async def restores_ended():
    """Wait for every background restore the wake started to end."""
    async with asyncio.timeout(5):
        while wake_module._restore_tasks:
            await asyncio.gather(
                *list(wake_module._restore_tasks.values()), return_exceptions=True
            )
            await asyncio.sleep(0)


async def wake(store, restorer, **kwargs):
    deps = WakeDependencies(store=store, workspace_suspension=restorer)
    result = await wake_job_workspace(JOB_ID, dependencies=deps, **kwargs)
    await restores_ended()
    return result


def test_the_restore_key_is_the_record_modules():
    from orchestrator.services.job_workspace_restore_record import (
        RESTORE_KEY as RECORD_KEY,
    )

    assert RESTORE_KEY == RECORD_KEY == "workspace_restore"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("row", "expected", "restored"),
    [
        # 1. No job, or no Kubernetes workspace.
        pytest.param(
            None, WakeResult(WakeState.UNAVAILABLE, "no job"), False, id="1-no-job"
        ),
        pytest.param(
            job(),
            WakeResult(WakeState.UNAVAILABLE, "no Kubernetes workspace"),
            False,
            id="1-no-workspace",
        ),
        pytest.param(
            job(ws=workspace("suspended", marker=True, provisioner="docker")),
            WakeResult(WakeState.UNAVAILABLE, "no Kubernetes workspace"),
            False,
            id="1-docker-workspace",
        ),
        # 2. Held.
        pytest.param(
            job(
                ws=workspace("suspended", marker=True),
                **{
                    RESTORE_KEY: {
                        "attempts": 5,
                        "held": True,
                        "last_error": "snapshot extraction failed on restore",
                    }
                },
            ),
            WakeResult(WakeState.HELD, "snapshot extraction failed on restore"),
            False,
            id="2-held",
        ),
        # 4. Ready and restored.
        pytest.param(
            job(ws=workspace("ready")), WakeResult(WakeState.READY), False, id="4-ready"
        ),
        pytest.param(
            job(ws=workspace("ready", marker=False)),
            WakeResult(WakeState.READY),
            False,
            id="4-ready-marker-false",
        ),
        pytest.param(
            job(
                ws=workspace("ready"),
                **{RESTORE_KEY: {"attempts": 2, "held": False}},
            ),
            WakeResult(WakeState.READY),
            False,
            id="4-ready-with-counted-attempts",
        ),
        # 5. A settle deletes the Pod.
        pytest.param(
            job(ws=workspace("retiring_process_zero")),
            WakeResult(WakeState.RELEASING),
            False,
            id="5-retiring",
        ),
        # 6. Restore, or continue a restore.
        pytest.param(
            job(ws=workspace("suspended", marker=True)),
            WakeResult(WakeState.WAKING),
            True,
            id="6-suspended",
        ),
        pytest.param(
            job(ws=workspace("ready", marker=True)),
            WakeResult(WakeState.WAKING),
            True,
            id="6-ready-not-restored",
        ),
        pytest.param(
            job(ws=workspace("restoring", marker=True)),
            WakeResult(WakeState.WAKING),
            True,
            id="6-restoring",
        ),
        # 7. The Pod is being created: a first creation finishes itself; the
        # new Pod of a restore (the marker) is continued as in rule 6.
        pytest.param(
            job(ws=workspace("created")),
            WakeResult(WakeState.WAKING),
            False,
            id="7-created",
        ),
        pytest.param(
            job(ws=workspace("creating", marker=False)),
            WakeResult(WakeState.WAKING),
            False,
            id="7-creating",
        ),
        pytest.param(
            job(ws=workspace("pending")),
            WakeResult(WakeState.WAKING),
            False,
            id="7-pending",
        ),
        pytest.param(
            job(ws=workspace("created", marker=True)),
            WakeResult(WakeState.WAKING),
            True,
            id="7-created-restore",
        ),
        pytest.param(
            job(ws=workspace("creating", marker=True)),
            WakeResult(WakeState.WAKING),
            True,
            id="7-creating-restore",
        ),
        pytest.param(
            job(ws=workspace("pending", marker=True)),
            WakeResult(WakeState.WAKING),
            True,
            id="7-pending-restore",
        ),
        # 8. Anything else.
        pytest.param(
            job(ws=workspace("failed")),
            WakeResult(WakeState.UNAVAILABLE, "failed"),
            False,
            id="8-failed",
        ),
        pytest.param(
            job(ws=workspace("suspended")),
            WakeResult(WakeState.UNAVAILABLE, "suspended"),
            False,
            id="8-suspended-without-marker",
        ),
        pytest.param(
            job(ws=workspace("deleted", pod=None)),
            WakeResult(WakeState.UNAVAILABLE, "deleted"),
            False,
            id="8-deleted",
        ),
        pytest.param(
            job(ws=workspace("deleted", marker=True)),
            WakeResult(WakeState.UNAVAILABLE, "deleted"),
            False,
            id="8-deleted-with-a-leftover-marker",
        ),
    ],
)
async def test_states(writes, row, expected, restored):
    store = FakeStore(row)
    restorer = suspension()

    assert await wake(store, restorer) == expected

    assert store.reads == 1
    if restored:
        restorer.restore.assert_awaited_once_with(WorkspaceOwner.job(JOB_ID))
    else:
        restorer.restore.assert_not_awaited()
    writes.finish.assert_not_awaited()
    writes.abandon.assert_not_awaited()
    writes.reset.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("phase", ["verified", "settling"])
@pytest.mark.parametrize("job_status", ["paused", "pending_review", "created"])
async def test_open_release_records(writes, job_status, phase):
    # The archive is whole and the Pod is gone: finished, then restored. It is
    # the finished record that makes the restore ask for the checksum.
    store = FakeStore(
        job(
            status=job_status,
            ws=workspace("suspended", marker=True),
            idle_release=release_record(phase),
            snapshot={"status": "available", "checksum_sha256": CHECKSUM},
        )
    )
    restorer = suspension()
    assert await wake(store, restorer) == WakeResult(WakeState.WAKING)
    writes.finish.assert_awaited_once_with(
        store,
        job_id=JOB_ID,
        release_id=RELEASE_ID,
        snapshot={},
        durations_ms={},
        archive_replaced=False,
    )
    restorer.restore.assert_awaited_once_with(WorkspaceOwner.job(JOB_ID))
    writes.abandon.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("phase", ["verified", "settling"])
@pytest.mark.parametrize(
    "snapshot",
    [
        {"status": "available", "checksum_sha256": "d" * 64},
        {"status": "capturing", "checksum_sha256": CHECKSUM},
        {"status": "capture_failed", "checksum_sha256": CHECKSUM},
        None,
    ],
    ids=["another-archive", "capturing", "capture-failed", "no-snapshot-record"],
)
async def test_a_release_whose_archive_may_be_replaced_ends_without_its_checksum(
    writes, snapshot, phase
):
    context = {"idle_release": release_record(phase)}
    if snapshot is not None:
        context["snapshot"] = snapshot
    store = FakeStore(job(ws=workspace("suspended", marker=True), **context))
    restorer = suspension()

    # The Pod is gone, so the release is over. It is never kept as `released`:
    # that would make every restore ask for a checksum the store may not have.
    assert await wake(store, restorer) == WakeResult(WakeState.WAKING)

    writes.finish.assert_awaited_once_with(
        store,
        job_id=JOB_ID,
        release_id=RELEASE_ID,
        snapshot={},
        durations_ms={},
        archive_replaced=True,
    )
    writes.abandon.assert_not_awaited()
    restorer.restore.assert_awaited_once_with(WorkspaceOwner.job(JOB_ID))


@pytest.mark.asyncio
@pytest.mark.parametrize("moved", [True, False], ids=["dropped", "drop-refused"])
@pytest.mark.parametrize("phase", ["recorded", "quiesced", "captured"])
async def test_a_release_that_never_took_its_pod_is_not_called_released(
    writes, phase, moved
):
    """The Pod went another way (it crashed, for example) before the release
    had a verified archive. The restore is the same; the history says what
    happened."""
    writes.abandon.return_value = moved
    store = FakeStore(
        job(
            ws=workspace("suspended", marker=True),
            idle_release=release_record(phase),
            snapshot={"status": "available", "checksum_sha256": CHECKSUM},
        )
    )
    restorer = suspension()

    assert await wake(store, restorer) == WakeResult(WakeState.WAKING)

    writes.abandon.assert_awaited_once_with(
        store,
        job_id=JOB_ID,
        release_id=RELEASE_ID,
        reason="pod_gone",
        durations_ms={},
    )
    writes.finish.assert_not_awaited()
    writes.age.assert_not_awaited()
    restorer.restore.assert_awaited_once_with(WorkspaceOwner.job(JOB_ID))


@pytest.mark.asyncio
async def test_a_young_recorded_release_may_still_be_quiescing(writes):
    writes.age.return_value = QUIESCE_WINDOW_SECONDS - 1
    store = FakeStore(
        job(ws=workspace("ready"), idle_release=release_record("recorded"))
    )
    restorer = suspension()

    assert await wake(store, restorer) == WakeResult(
        WakeState.RELEASING, "quiesce may be running"
    )

    writes.age.assert_awaited_once_with(store, job_id=JOB_ID, release_id=RELEASE_ID)
    writes.abandon.assert_not_awaited()
    restorer.restore.assert_not_awaited()


@pytest.mark.asyncio
async def test_an_older_recorded_release_is_dropped_as_interrupted(writes):
    writes.age.return_value = QUIESCE_WINDOW_SECONDS
    store = FakeStore(
        job(ws=workspace("ready"), idle_release=release_record("recorded"))
    )
    restorer = suspension()

    assert await wake(store, restorer) == WakeResult(WakeState.READY)

    writes.abandon.assert_awaited_once_with(
        store,
        job_id=JOB_ID,
        release_id=RELEASE_ID,
        reason="interrupted",
        durations_ms={},
    )
    restorer.restore.assert_not_awaited()
    assert store.reads == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("phase", ["quiesced", "captured", "verified", "settling"])
async def test_a_later_release_on_a_ready_workspace_is_dropped_as_person_acted(
    writes, phase
):
    store = FakeStore(job(ws=workspace("ready"), idle_release=release_record(phase)))
    restorer = suspension()

    assert await wake(store, restorer) == WakeResult(WakeState.READY)

    writes.abandon.assert_awaited_once_with(
        store,
        job_id=JOB_ID,
        release_id=RELEASE_ID,
        reason="person_acted",
        durations_ms={},
    )
    # The phase arms the notice; the age is not asked.
    writes.age.assert_not_awaited()
    restorer.restore.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("phase", ["recorded", "captured"])
async def test_a_refused_drop_is_releasing(writes, phase):
    writes.abandon.return_value = False
    store = FakeStore(job(ws=workspace("ready"), idle_release=release_record(phase)))
    restorer = suspension()

    assert await wake(store, restorer) == WakeResult(WakeState.RELEASING)

    writes.abandon.assert_awaited_once()
    restorer.restore.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_recorded_release_that_is_gone_is_no_release(writes):
    writes.age.return_value = None
    store = FakeStore(
        job(ws=workspace("ready"), idle_release=release_record("recorded"))
    )

    assert await wake(store, suspension()) == WakeResult(WakeState.READY)

    writes.abandon.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "row",
    [
        pytest.param(
            job(
                ws=workspace("ready"),
                idle_release=release_record("captured", pod=OTHER_POD),
            ),
            id="another-pod-ready",
        ),
        pytest.param(
            job(ws=workspace("ready"), idle_release=release_record("released")),
            id="released-record",
        ),
    ],
)
async def test_records_the_wake_leaves_alone(writes, row):
    store = FakeStore(row)
    restorer = suspension()

    assert await wake(store, restorer) == WakeResult(WakeState.READY)

    writes.finish.assert_not_awaited()
    writes.abandon.assert_not_awaited()
    writes.age.assert_not_awaited()
    restorer.restore.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "row",
    [
        # Ended under restore: the restore's new Pod, with the marker, and
        # its hold.
        pytest.param(
            job(
                status="cancelled",
                ws=workspace("ready", marker=True),
                **{
                    RESTORE_KEY: {
                        "attempts": 5,
                        "held": True,
                        "last_error": "snapshot extraction failed on restore",
                    }
                },
            ),
            id="cancelled-under-a-held-restore",
        ),
        pytest.param(
            job(
                status="completed",
                ws=workspace("suspended", marker=True),
                idle_release=release_record("settling"),
                snapshot={"status": "available", "checksum_sha256": CHECKSUM},
            ),
            id="completed-asleep-under-its-release",
        ),
        pytest.param(
            job(
                status="cancelled",
                ws=workspace("ready"),
                idle_release=release_record("settling"),
            ),
            id="cancelled-job-ready",
        ),
        pytest.param(
            job(
                status="completed",
                ws=workspace("ready"),
                idle_release=release_record("recorded"),
            ),
            id="completed-job-ready",
        ),
        pytest.param(
            job(
                status="failed",
                ws=workspace("ready"),
                idle_release=release_record("captured"),
            ),
            id="failed-job-ready",
        ),
        pytest.param(
            job(status="failed", **{RESTORE_KEY: {"held": True}}),
            id="failed-held-without-a-workspace",
        ),
    ],
)
async def test_the_wake_restores_nothing_for_a_job_that_ended(writes, row):
    store = FakeStore(row)
    restorer = suspension()

    # Not even a person's retry of a hold restores or resets anything.
    assert await wake(store, restorer, retry_held=True) == WakeResult(
        WakeState.UNAVAILABLE, "job ended"
    )

    assert store.reads == 1
    restorer.restore.assert_not_awaited()
    for write in vars(writes).values():
        write.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_record_of_another_pod_is_not_finished(writes):
    store = FakeStore(
        job(
            ws=workspace("suspended", marker=True),
            idle_release=release_record("settling", pod=OTHER_POD),
            snapshot={"status": "available", "checksum_sha256": CHECKSUM},
        )
    )
    restorer = suspension()

    # Left alone by rule 3; rule 6 restores the workspace it names.
    assert await wake(store, restorer) == WakeResult(WakeState.WAKING)

    writes.finish.assert_not_awaited()
    writes.abandon.assert_not_awaited()
    restorer.restore.assert_awaited_once()


@pytest.mark.asyncio
async def test_a_settling_record_alone_is_not_releasing(writes):
    store = FakeStore(
        job(
            ws=workspace("ready"),
            idle_release=release_record("settling", pod=OTHER_POD),
        )
    )

    assert await wake(store, suspension()) == WakeResult(WakeState.READY)

    writes.abandon.assert_not_awaited()
    writes.finish.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("inline", [False, True], ids=["background", "inline"])
async def test_two_concurrent_wakes_extract_once(writes, inline):
    store = FakeStore(job(ws=workspace("suspended", marker=True)))
    entered, release = asyncio.Event(), asyncio.Event()

    async def restore(owner):
        entered.set()
        await release.wait()
        return True

    restorer = suspension(AsyncMock(side_effect=restore))
    deps = WakeDependencies(store=store, workspace_suspension=restorer)

    first = asyncio.create_task(
        wake_job_workspace(JOB_ID, dependencies=deps, inline=inline)
    )
    await asyncio.wait_for(entered.wait(), 5)
    second = await wake_job_workspace(JOB_ID, dependencies=deps, inline=inline)

    assert second == WakeResult(WakeState.WAKING)
    if inline:
        # The first call still waits for its own restore.
        assert not first.done()
    release.set()
    assert await asyncio.wait_for(first, 5) == WakeResult(WakeState.WAKING)
    await restores_ended()
    assert restorer.restore.await_count == 1
    assert wake_module._restore_tasks == {}

    # The restore ended; its Pod is published but not restored yet: a new wake
    # continues it with a second task.
    store.row["context"]["workspace_container"] = workspace("ready", marker=True)
    assert await wake(store, restorer) == WakeResult(WakeState.WAKING)
    assert restorer.restore.await_count == 2

    # Restored: no further task.
    store.row["context"]["workspace_container"] = workspace("ready", marker=False)
    assert await wake(store, restorer) == WakeResult(WakeState.READY)
    assert restorer.restore.await_count == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("inline", [False, True], ids=["background", "inline"])
async def test_a_slow_new_pod_is_continued(writes, inline):
    # A restore whose new Pod was not Ready within the creation's wait: the
    # creation left it `creating` with the marker, its reservation settled.
    store = FakeStore(job(ws=workspace("creating", marker=True)))
    restorer = suspension()

    assert await wake(store, restorer, inline=inline) == WakeResult(WakeState.WAKING)

    restorer.restore.assert_awaited_once_with(WorkspaceOwner.job(JOB_ID))


@pytest.mark.parametrize(
    ("row", "needs"),
    [
        pytest.param(job(ws=workspace("suspended", marker=True)), True, id="suspended"),
        pytest.param(job(ws=workspace("suspended")), True, id="suspended-no-marker"),
        pytest.param(job(ws=workspace("restoring")), True, id="restoring"),
        pytest.param(job(ws=workspace("retiring_process_zero")), True, id="retiring"),
        pytest.param(job(ws=workspace("ready", marker=True)), True, id="ready-marker"),
        pytest.param(
            job(ws=workspace("creating", marker=True)), True, id="creating-marker"
        ),
        pytest.param(
            job(ws=workspace("failed", marker=True)), True, id="failed-marker"
        ),
        # A deleted workspace is gone: its marker is a leftover of a job that
        # ended under restore, and nothing is restored from it.
        pytest.param(
            job(ws=workspace("deleted", marker=True)), False, id="deleted-marker"
        ),
        pytest.param(
            job(ws=workspace("ready"), **{RESTORE_KEY: {"held": True}}),
            True,
            id="held",
        ),
        pytest.param(
            job(ws=workspace("ready"), idle_release=release_record("recorded")),
            True,
            id="open-record",
        ),
        # S41: a record of another Pod is the wake's to leave alone, and so
        # it holds nothing.
        pytest.param(
            job(
                ws=workspace("ready"),
                idle_release=release_record("settling", pod=OTHER_POD),
            ),
            False,
            id="open-record-of-another-pod",
        ),
        pytest.param(job(ws=workspace("ready")), False, id="ready"),
        pytest.param(
            job(ws=workspace("ready", marker=False)), False, id="ready-restored"
        ),
        pytest.param(job(ws=workspace("creating")), False, id="first-creation"),
        pytest.param(job(ws=workspace("failed")), False, id="failed"),
        pytest.param(job(), False, id="no-workspace"),
        pytest.param(
            job(ws=workspace("ready"), idle_release=release_record("released")),
            False,
            id="released-record",
        ),
        pytest.param(
            job(ws=workspace("ready"), **{RESTORE_KEY: {"attempts": 2, "held": False}}),
            False,
            id="counted-not-held",
        ),
        pytest.param(
            job(ws=workspace("suspended", marker=True, provisioner="docker")),
            False,
            id="docker",
        ),
        pytest.param(
            {
                "id": JOB_ID,
                "status": "created",
                "context": '{"workspace_container": {"status": "suspended", '
                '"provisioner": "k8s", "_snapshot_restore_required": true}}',
            },
            True,
            id="context-as-text",
        ),
        pytest.param(
            {"id": JOB_ID, "status": "created", "context": None},
            False,
            id="null-context",
        ),
    ],
)
def test_job_workspace_needs_wake(row, needs):
    assert job_workspace_needs_wake(row) is needs


@pytest.mark.parametrize(
    ("row", "needs"),
    [
        # The row a capture that replaced the archive after the release's
        # verify leaves: the restore made Pod B and is done; the record names
        # Pod A, which the release deleted.
        pytest.param(
            job(
                status="waiting",
                ws=workspace("ready", marker=False, pod=OTHER_POD),
                idle_release=release_record("settling"),
            ),
            False,
            id="restored-under-a-record-of-another-pod",
        ),
        pytest.param(
            job(
                status="waiting",
                ws=workspace("ready", marker=False),
                idle_release=release_record("settling"),
            ),
            True,
            id="restored-under-a-record-of-its-own-pod",
        ),
        pytest.param(
            job(idle_release=release_record("recorded")),
            False,
            id="open-record-without-a-workspace",
        ),
        pytest.param(
            job(
                ws=workspace("ready", provisioner="docker"),
                idle_release=release_record("recorded"),
            ),
            False,
            id="open-record-without-a-kubernetes-workspace",
        ),
        pytest.param(
            job(
                ws=workspace("ready", pod=None),
                idle_release=release_record("recorded"),
            ),
            False,
            id="open-record-on-a-workspace-without-a-pod",
        ),
        pytest.param(
            job(**{RESTORE_KEY: {"held": True}}),
            True,
            id="held-without-a-workspace",
        ),
    ]
    # The job ended while a release of its Pod was open (one cut off by an
    # orchestrator restart), and the job-end teardown deleted that Pod: the
    # `deleted` record keeps its UID. The record holds nothing, for the ended
    # job and for the same job once a Resume queued it again, also with the
    # marker a restore left.
    + [
        pytest.param(
            job(
                status=status,
                ws=workspace("deleted", marker=marker),
                idle_release=release_record(phase),
            ),
            False,
            id=f"deleted-{status}-{'marker' if marker else 'no-marker'}-{phase}",
        )
        for status in ("cancelled", "paused")
        for marker in (None, True)
        for phase in ("recorded", "quiesced", "captured", "verified", "settling")
    ],
)
def test_an_open_release_record_holds_only_the_job_whose_pod_it_names(row, needs):
    assert job_workspace_needs_wake(row) is needs


def test_a_workspace_inherited_from_a_parent_is_not_the_jobs_own():
    # The step overlays the parent's workspace onto a subjob's context in
    # memory; that workspace is the parent's to wake, never the subjob's.
    subjob = job(
        ws=workspace("ready", marker=True),
        inherits_parent_workspace=True,
        idle_release=release_record("recorded"),
        **{RESTORE_KEY: {"held": True}},
    )
    subjob["parent_job_id"] = "8e7d6c5b-4a39-4281-9f0e-1d2c3b4a5f6e"

    assert job_workspace_needs_wake(subjob) is False
    # Without a parent the flag names no other owner: the workspace is its own.
    del subjob["parent_job_id"]
    assert job_workspace_needs_wake(subjob) is True


#: The contract ``_upgrade_job_to_vm_internal`` writes.
VM_UPGRADE_CONTRACT = {
    "version": 1,
    "requested_backend": "vm",
    "assigned_backend": "vm",
    "assignment_source": "operator_vm_upgrade",
}


def upgraded_job(*, ws, **context):
    """A job after its VM upgrade: the contract assigns the VM tier, the VM
    is requested, and the container the job ran in before is left over."""
    row = job(
        ws=ws,
        _workspace_contract=VM_UPGRADE_CONTRACT,
        vm={"requested": True, "upgrade_from": "container"},
        **context,
    )
    row["config_override"] = {"workspace": {"backend": "vm"}}
    return row


#: What the container left over by a VM upgrade can look like: it may have
#: been put to sleep while the job waited for the upgrade in pending_review.
VM_LEFTOVERS = [
    pytest.param({"ws": workspace("suspended", marker=True)}, id="asleep"),
    pytest.param({"ws": workspace("ready", marker=True)}, id="not-restored"),
    pytest.param({"ws": workspace("retiring_process_zero")}, id="retiring"),
    pytest.param(
        {
            "ws": workspace("suspended", marker=True),
            RESTORE_KEY: {"attempts": 5, "held": True, "last_error": "boom"},
        },
        id="held",
    ),
    pytest.param(
        {"ws": workspace("ready"), "idle_release": release_record("captured")},
        id="open-record",
    ),
]


@pytest.mark.parametrize("leftover", VM_LEFTOVERS)
def test_a_job_in_a_vm_has_no_container_to_wake(leftover):
    row = upgraded_job(**leftover)
    assert job_needs_vm(row) is True

    assert job_workspace_needs_wake(row) is False


@pytest.mark.asyncio
@pytest.mark.parametrize("inline", [True, False])
@pytest.mark.parametrize("leftover", VM_LEFTOVERS)
async def test_the_wake_of_a_job_in_a_vm_is_ready_and_touches_nothing(
    writes, leftover, inline
):
    store = FakeStore(upgraded_job(**leftover))
    restorer = suspension()

    # Even a person's retry of a hold restores and resets nothing.
    result = await wake(store, restorer, inline=inline, retry_held=True)

    assert result == WakeResult(WakeState.READY)
    restorer.restore.assert_not_awaited()
    assert store.reads == 1
    for write in vars(writes).values():
        write.assert_not_awaited()


def vm_job_without_its_disk(status="paused", error=RESTORE_VOLUME_MISSING, **vm):
    """The dispatcher held it: the kept disk of its VM is not there."""
    row = upgraded_job(
        ws=workspace("suspended", marker=True),
        **{RESTORE_KEY: {"held": True, "last_error": error, "vm_disk": "disk-1"}},
    )
    row["status"] = status
    row["context"]["vm"].update(vm)
    return row


@pytest.mark.asyncio
@pytest.mark.parametrize("retry_held", [True, False])
@pytest.mark.parametrize("error", [RESTORE_VOLUME_MISSING, RESTORE_VOLUME_REPLACED])
@pytest.mark.parametrize("vm", [{}, {"status": "ready"}], ids=["no-vm", "ready"])
async def test_a_job_in_a_vm_waits_for_a_person_when_its_disk_is_missing(
    writes, vm, error, retry_held
):
    row = vm_job_without_its_disk(error=error, **vm)
    store = FakeStore(row)
    restorer = suspension()

    assert job_workspace_needs_wake(row) is True
    assert await wake(store, restorer, retry_held=retry_held) == WakeResult(
        WakeState.HELD, error
    )

    # The container from before the upgrade is not restored for it.
    restorer.restore.assert_not_awaited()
    for write in vars(writes).values():
        write.assert_not_awaited()
    for hold_reset in (True, False):
        assert workspace_wake_message(row, hold_reset=hold_reset) == (
            VOLUME_REPLACED_MESSAGE
            if error == RESTORE_VOLUME_REPLACED
            else VOLUME_GONE_MESSAGE
        )


def test_its_old_container_is_not_what_a_resume_replaces():
    from orchestrator.services.job_controls import _held_restore_of_a_deleted_workspace

    row = vm_job_without_its_disk()
    row["context"]["workspace_container"] = workspace("deleted")

    assert _held_restore_of_a_deleted_workspace(JOB_ID, row) is False


@pytest.mark.parametrize(
    ("status", "waits"),
    [
        ("created", True),
        ("waiting", True),
        # It can be assigned again by hand.
        ("failed", True),
        ("cancelled", False),
        ("completed", False),
    ],
)
def test_an_ended_job_does_not_wait_for_its_disk(status, waits):
    assert job_workspace_needs_wake(vm_job_without_its_disk(status)) is waits


def test_a_malformed_contract_keeps_the_containers_wake():
    # No contract and no configured backend, with both a VM request and a
    # container: the contract is ambiguous, and job_needs_vm says False.
    row = job(ws=workspace("suspended", marker=True), vm={"requested": True})
    assert job_needs_vm(row) is False

    assert job_workspace_needs_wake(row) is True


#: Rows of a job that has not ended for which the wake answers READY without
#: ``retry_held``, and how its writes leave the record.
READY_ROWS = [
    pytest.param(job(ws=workspace("ready")), id="ready"),
    pytest.param(job(ws=workspace("ready", marker=False)), id="restored"),
    pytest.param(
        job(ws=workspace("ready"), **{RESTORE_KEY: {"attempts": 2, "held": False}}),
        id="counted-not-held",
    ),
    pytest.param(
        job(ws=workspace("ready"), idle_release=release_record("released")),
        id="released-record",
    ),
    pytest.param(
        job(ws=workspace("ready"), idle_release={"phase": "quiesced"}),
        id="unreadable-record",
    ),
    pytest.param(
        job(ws=workspace("ready"), idle_release=release_record("recorded")),
        id="older-recorded-record-dropped",
    ),
    *(
        pytest.param(
            job(ws=workspace("ready"), idle_release=release_record(phase)),
            id=f"{phase}-record-dropped",
        )
        for phase in ("quiesced", "captured", "verified", "settling")
    ),
    *(
        pytest.param(
            job(
                ws=workspace("ready", marker=False, pod=OTHER_POD),
                idle_release=release_record(phase),
            ),
            id=f"{phase}-record-of-another-pod",
        )
        for phase in ("recorded", "quiesced", "captured", "verified", "settling")
    ),
    pytest.param(
        job(ws=workspace("ready", pod=None), idle_release=release_record("captured")),
        id="record-on-a-workspace-without-a-pod",
    ),
    *(
        pytest.param(upgraded_job(**leftover.values[0]), id=f"vm-{leftover.id}")
        for leftover in VM_LEFTOVERS
    ),
]


@pytest.mark.asyncio
@pytest.mark.parametrize("job_status", ["paused", "pending_review", "waiting"])
@pytest.mark.parametrize("row", READY_ROWS)
async def test_after_ready_the_row_needs_no_wake(writes, row, job_status):
    """On a fresh row, whenever the wake answers READY (without
    ``retry_held``), the row as the wake left it needs no wake: a caller that
    reads it again goes on. A job that ended is not in this list: the wake
    answers UNAVAILABLE for it and leaves its records alone."""
    row = copy.deepcopy(row)
    row["status"] = job_status
    store = FakeStore(row)

    async def abandon(_store, *, job_id, release_id, reason, durations_ms):
        # As the store does: the record moves to ``last_idle_release``.
        context = store.row["context"]
        context["last_idle_release"] = context.pop("idle_release")
        return True

    writes.abandon.side_effect = abandon
    restorer = suspension()

    assert await wake(store, restorer) == WakeResult(WakeState.READY)

    assert job_workspace_needs_wake(await store.get_job(JOB_ID)) is False
    restorer.restore.assert_not_awaited()
    writes.reset.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("switch", [None, "false"])
async def test_wake_needs_no_switch(writes, monkeypatch, switch):
    if switch is None:
        monkeypatch.delenv("CONTAINER_IDLE_RELEASE_ENABLED", raising=False)
    else:
        monkeypatch.setenv("CONTAINER_IDLE_RELEASE_ENABLED", switch)
    store = FakeStore(job(ws=workspace("suspended", marker=True)))
    restorer = suspension()

    assert await wake(store, restorer) == WakeResult(WakeState.WAKING)

    restorer.restore.assert_awaited_once_with(WorkspaceOwner.job(JOB_ID))


@pytest.mark.asyncio
async def test_a_held_workspace_is_not_retried_without_the_flag(writes):
    held = {
        "attempts": 5,
        "held": True,
        "held_at": "2026-12-02T02:00:00+00:00",
        "last_error": "restore exception",
    }
    store = FakeStore(
        job(ws=workspace("suspended", marker=True), **{RESTORE_KEY: held})
    )
    restorer = suspension()

    assert await wake(store, restorer) == WakeResult(
        WakeState.HELD, "restore exception"
    )
    restorer.restore.assert_not_awaited()
    writes.reset.assert_not_awaited()

    assert await wake(store, restorer, retry_held=True) == WakeResult(WakeState.WAKING)
    writes.reset.assert_awaited_once_with(store, job_id=JOB_ID)
    restorer.restore.assert_awaited_once_with(WorkspaceOwner.job(JOB_ID))


@pytest.mark.asyncio
async def test_inline_awaits_the_restore(writes):
    store = FakeStore(job(ws=workspace("suspended", marker=True)))
    finished = []

    async def restore(owner):
        for _ in range(5):
            await asyncio.sleep(0)
        finished.append(owner)
        return True

    restorer = suspension(AsyncMock(side_effect=restore))
    deps = WakeDependencies(store=store, workspace_suspension=restorer)

    result = await wake_job_workspace(JOB_ID, dependencies=deps, inline=True)

    # Restored, and still WAKING: the caller finds READY on its next pass.
    assert result == WakeResult(WakeState.WAKING)
    assert finished == [WorkspaceOwner.job(JOB_ID)]
    assert store.reads == 1
    writes.read_record.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("record", "expected"),
    [
        (None, WakeResult(WakeState.WAKING)),
        (
            {"attempts": 1, "held": False, "last_error": "x"},
            WakeResult(WakeState.WAKING),
        ),
        (
            {
                "attempts": 5,
                "held": True,
                "last_error": "snapshot extraction failed on restore",
            },
            WakeResult(WakeState.HELD, "snapshot extraction failed on restore"),
        ),
    ],
    ids=["no-record", "counted", "held-now"],
)
async def test_a_failed_inline_restore_reads_the_record_once(writes, record, expected):
    writes.read_record.return_value = record
    store = FakeStore(job(ws=workspace("ready", marker=True)))
    restorer = suspension(AsyncMock(return_value=False))
    deps = WakeDependencies(store=store, workspace_suspension=restorer)

    assert await wake_job_workspace(JOB_ID, dependencies=deps, inline=True) == expected

    writes.read_record.assert_awaited_once_with(store, job_id=JOB_ID)
    assert store.reads == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("inline", [False, True], ids=["background", "inline"])
async def test_a_failing_restore_task_does_not_raise(writes, caplog, inline):
    caplog.set_level(logging.ERROR, logger=wake_module.__name__)
    store = FakeStore(job(ws=workspace("suspended", marker=True)))
    restorer = suspension(AsyncMock(side_effect=RuntimeError("apiserver gone")))
    deps = WakeDependencies(store=store, workspace_suspension=restorer)
    loop = asyncio.get_running_loop()
    unretrieved = []
    loop.set_exception_handler(lambda _loop, context: unretrieved.append(context))
    try:
        result = await wake_job_workspace(JOB_ID, dependencies=deps, inline=inline)
        await restores_ended()
    finally:
        loop.set_exception_handler(None)

    assert result == WakeResult(WakeState.WAKING)
    restorer.restore.assert_awaited_once()
    assert wake_module._restore_tasks == {}
    assert unretrieved == []
    [logged] = [r for r in caplog.records if r.name == wake_module.__name__]
    assert str(logged.exc_info[1]) == "apiserver gone"


@pytest.mark.asyncio
@pytest.mark.parametrize("first", ["inline", "background"])
async def test_an_inline_and_a_background_wake_share_one_restore(writes, first):
    # The dispatcher's inline wake and the tick's background wake run on the
    # same leader: whichever starts the restore, the other answers WAKING.
    store = FakeStore(job(ws=workspace("ready", marker=True)))
    entered, release = asyncio.Event(), asyncio.Event()

    async def restore(owner):
        entered.set()
        await release.wait()
        return True

    restorer = suspension(AsyncMock(side_effect=restore))
    deps = WakeDependencies(store=store, workspace_suspension=restorer)

    started = asyncio.create_task(
        wake_job_workspace(JOB_ID, dependencies=deps, inline=first == "inline")
    )
    await asyncio.wait_for(entered.wait(), 5)
    other = await wake_job_workspace(
        JOB_ID, dependencies=deps, inline=first != "inline"
    )

    assert other == WakeResult(WakeState.WAKING)
    assert restorer.restore.await_count == 1
    assert len(wake_module._restore_tasks) == 1
    release.set()
    assert await asyncio.wait_for(started, 5) == WakeResult(WakeState.WAKING)
    await restores_ended()
    assert restorer.restore.await_count == 1


def unending_restore(events):
    """A restore that never ends by itself; cancelled, it lets go of its
    restore work (``"released"``) before it ends."""

    async def restore(owner):
        try:
            await asyncio.Event().wait()
        finally:
            events.append(("released", owner))

    return restore


@pytest.mark.asyncio
async def test_a_background_restore_is_bounded(writes, caplog, monkeypatch):
    caplog.set_level(logging.WARNING, logger=wake_module.__name__)
    monkeypatch.setenv("CONTAINER_RESTORE_MAX_ATTEMPTS", "4")
    store = FakeStore(job(ws=workspace("ready", marker=True)))
    events = []
    writes.attempt.side_effect = lambda *args, **kwargs: events.append(
        ("counted", args, kwargs)
    )
    restorer = suspension(AsyncMock(side_effect=unending_restore(events)))
    deps = WakeDependencies(
        store=store, workspace_suspension=restorer, preflight_timeout_seconds=0.05
    )

    assert await wake_job_workspace(JOB_ID, dependencies=deps) == WakeResult(
        WakeState.WAKING
    )
    [task] = wake_module._restore_tasks.values()
    assert await asyncio.wait_for(task, 5) is False
    await asyncio.sleep(0)

    # Counted once, as a failed attempt, after the restore let go of its work.
    assert events == [
        ("released", WorkspaceOwner.job(JOB_ID)),
        (
            "counted",
            (store,),
            {"job_id": JOB_ID, "error": "restore timed out", "max_attempts": 4},
        ),
    ]
    assert wake_module.RESTORE_TIMED_OUT == "restore timed out"
    assert wake_module._restore_tasks == {}
    [warning] = [r for r in caplog.records if r.name == wake_module.__name__]
    assert warning.levelno == logging.WARNING
    assert "did not end within" in warning.getMessage()
    assert "counted one attempt" in warning.getMessage()
    # A later wake starts a new restore.
    assert await wake_job_workspace(JOB_ID, dependencies=deps) == WakeResult(
        WakeState.WAKING
    )
    [again] = wake_module._restore_tasks.values()
    assert again is not task
    assert await asyncio.wait_for(again, 5) is False
    assert restorer.restore.await_count == 2
    assert writes.attempt.await_count == 2


@pytest.mark.asyncio
async def test_a_give_back_that_fails_at_a_held_bounded_restore_says_so(
    writes, caplog, monkeypatch
):
    caplog.set_level(logging.INFO, logger=wake_module.__name__)
    monkeypatch.setenv("CONTAINER_RESTORE_MAX_ATTEMPTS", "1")
    store = FakeStore(job(ws=workspace("ready", marker=True)))
    writes.attempt.return_value = {"attempts": 1, "held": True, "held_at": "t"}
    restorer = suspension(AsyncMock(side_effect=unending_restore([])))
    restorer.retire_held_restore_pod = AsyncMock(
        side_effect=RuntimeError("the database could not be read")
    )
    deps = WakeDependencies(
        store=store, workspace_suspension=restorer, preflight_timeout_seconds=0.05
    )

    assert await wake_job_workspace(JOB_ID, dependencies=deps) == WakeResult(
        WakeState.WAKING
    )
    [task] = wake_module._restore_tasks.values()
    assert await asyncio.wait_for(task, 5) is False

    restorer.retire_held_restore_pod.assert_awaited_once_with(JOB_ID)
    bounded, give_back = [r for r in caplog.records if r.name == wake_module.__name__]
    assert "did not end within" in bounded.getMessage()
    assert give_back.levelno == logging.WARNING
    assert give_back.getMessage() == (
        f"The Pod of job {JOB_ID}, whose restore is held, could not be given "
        "back: the database could not be read"
    )


@pytest.mark.asyncio
async def test_a_timed_out_restore_whose_count_fails_is_logged_only(writes, caplog):
    caplog.set_level(logging.WARNING, logger=wake_module.__name__)
    store = FakeStore(job(ws=workspace("ready", marker=True)))
    writes.attempt.side_effect = RuntimeError("response lost")
    restorer = suspension(AsyncMock(side_effect=unending_restore([])))
    deps = WakeDependencies(
        store=store, workspace_suspension=restorer, preflight_timeout_seconds=0.05
    )

    assert await wake_job_workspace(JOB_ID, dependencies=deps) == WakeResult(
        WakeState.WAKING
    )
    [task] = wake_module._restore_tasks.values()
    assert await asyncio.wait_for(task, 5) is False
    await asyncio.sleep(0)

    writes.attempt.assert_awaited_once()
    assert wake_module._restore_tasks == {}
    [_warning, error] = [r for r in caplog.records if r.name == wake_module.__name__]
    assert error.levelno == logging.ERROR
    assert "was not counted" in error.getMessage()
    writes.reset.assert_not_awaited()
    writes.finish.assert_not_awaited()
    writes.abandon.assert_not_awaited()


def restore_that_finishes_then_hangs(store, events):
    """A restore that completed its work (the marker is cleared on the row)
    and is then held up in its last database round trip until cancelled."""

    async def restore(owner):
        store.row["context"]["workspace_container"][MARKER] = False
        try:
            await asyncio.Event().wait()
        finally:
            events.append(("released", owner))

    return restore


async def run_into_the_bound(store, restore):
    deps = WakeDependencies(
        store=store,
        workspace_suspension=suspension(AsyncMock(side_effect=restore)),
        preflight_timeout_seconds=0.05,
    )
    assert await wake_job_workspace(JOB_ID, dependencies=deps) == WakeResult(
        WakeState.WAKING
    )
    [task] = wake_module._restore_tasks.values()
    result = await asyncio.wait_for(task, 5)
    await asyncio.sleep(0)
    return result


@pytest.mark.asyncio
async def test_a_restore_that_finished_as_its_bound_expired_is_not_counted(
    writes, caplog
):
    caplog.set_level(logging.INFO, logger=wake_module.__name__)
    store = FakeStore(job(ws=workspace("ready", marker=True)))
    events = []

    finished = await run_into_the_bound(
        store, restore_that_finishes_then_hangs(store, events)
    )

    # The workspace is restored: no failed attempt, so nothing can hold it.
    writes.attempt.assert_not_awaited()
    assert finished is True
    assert events == [("released", WorkspaceOwner.job(JOB_ID))]
    assert wake_module._restore_tasks == {}
    [logged] = [r for r in caplog.records if r.name == wake_module.__name__]
    assert logged.levelno == logging.INFO
    assert "not counted" in logged.getMessage()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "after",
    [
        pytest.param(workspace("ready", marker=True), id="marker-still-set"),
        pytest.param(workspace("creating", marker=True), id="new-pod-not-ready"),
        pytest.param(workspace("suspended"), id="not-ready"),
    ],
)
async def test_a_restore_cut_off_before_its_workspace_was_restored_is_counted(
    writes, monkeypatch, after
):
    monkeypatch.setenv("CONTAINER_RESTORE_MAX_ATTEMPTS", "4")
    store = FakeStore(job(ws=workspace("ready", marker=True)))

    async def restore(owner):
        store.row["context"]["workspace_container"] = dict(after)
        await asyncio.Event().wait()

    assert await run_into_the_bound(store, restore) is False

    writes.attempt.assert_awaited_once_with(
        store, job_id=JOB_ID, error="restore timed out", max_attempts=4
    )


class StoreThatFailsAfterTheFirstRead(FakeStore):
    async def get_job(self, job_id):
        if self.reads:
            self.reads += 1
            raise ConnectionError("database gone")
        return await super().get_job(job_id)


@pytest.mark.asyncio
async def test_a_timed_out_restore_whose_job_cannot_be_read_again_is_not_counted(
    writes, caplog
):
    # A missed count is retried by the next wake; a wrong one can hold a
    # healthy job.
    caplog.set_level(logging.INFO, logger=wake_module.__name__)
    store = StoreThatFailsAfterTheFirstRead(job(ws=workspace("ready", marker=True)))

    assert await run_into_the_bound(store, unending_restore([])) is False

    assert store.reads == 2
    writes.attempt.assert_not_awaited()
    [logged] = [r for r in caplog.records if r.name == wake_module.__name__]
    assert logged.levelno == logging.WARNING
    assert "not counted" in logged.getMessage()


@pytest.mark.asyncio
async def test_a_bounded_restore_cancelled_at_shutdown_counts_nothing(writes):
    store = FakeStore(job(ws=workspace("ready", marker=True)))
    events = []
    restorer = suspension(AsyncMock(side_effect=unending_restore(events)))
    deps = WakeDependencies(
        store=store, workspace_suspension=restorer, preflight_timeout_seconds=30
    )

    assert await wake_job_workspace(JOB_ID, dependencies=deps) == WakeResult(
        WakeState.WAKING
    )
    [task] = wake_module._restore_tasks.values()
    await asyncio.sleep(0)
    async with asyncio.timeout(2):
        await wake_module.cancel_background_restores()

    assert task.cancelled()
    assert events == [("released", WorkspaceOwner.job(JOB_ID))]
    writes.attempt.assert_not_awaited()
    assert wake_module._restore_tasks == {}


@pytest.mark.asyncio
@pytest.mark.parametrize("limit", [None, 0, -1, "1800"])
async def test_without_a_positive_bound_a_background_restore_runs_on(writes, limit):
    # Read as the dispatcher reads its preflight timeout: no positive number,
    # no limit.
    store = FakeStore(job(ws=workspace("ready", marker=True)))
    release = asyncio.Event()

    async def restore(owner):
        await release.wait()
        return True

    restorer = suspension(AsyncMock(side_effect=restore))
    deps = WakeDependencies(
        store=store, workspace_suspension=restorer, preflight_timeout_seconds=limit
    )

    assert await wake_job_workspace(JOB_ID, dependencies=deps) == WakeResult(
        WakeState.WAKING
    )
    [task] = wake_module._restore_tasks.values()
    await asyncio.sleep(0.1)
    assert not task.done()
    release.set()
    assert await asyncio.wait_for(task, 5) is True


@pytest.mark.asyncio
async def test_an_inline_restore_is_bounded_by_its_caller_only(writes):
    store = FakeStore(job(ws=workspace("ready", marker=True)))
    finished = []

    async def restore(owner):
        await asyncio.sleep(0.2)
        finished.append(owner)
        return True

    restorer = suspension(AsyncMock(side_effect=restore))
    deps = WakeDependencies(
        store=store, workspace_suspension=restorer, preflight_timeout_seconds=0.01
    )

    assert await wake_job_workspace(
        JOB_ID, dependencies=deps, inline=True
    ) == WakeResult(WakeState.WAKING)
    assert finished == [WorkspaceOwner.job(JOB_ID)]


@pytest.mark.asyncio
async def test_a_task_of_another_loop_does_not_block_the_wake(writes):
    # The task of a loop that is not the running one (a closed loop is never
    # the running one either) never ends here.
    other = asyncio.new_event_loop()
    runner = threading.Thread(target=other.run_forever, daemon=True)
    runner.start()

    async def hangs():
        await asyncio.Event().wait()

    async def start(coro):
        return asyncio.get_running_loop().create_task(coro)

    async def cancel(task):
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    foreign = asyncio.run_coroutine_threadsafe(start(hangs()), other).result(5)
    try:
        wake_module._restore_tasks[JOB_ID] = foreign
        store = FakeStore(job(ws=workspace("ready", marker=True)))
        restorer = suspension()
        deps = WakeDependencies(store=store, workspace_suspension=restorer)

        assert await wake_job_workspace(JOB_ID, dependencies=deps) == WakeResult(
            WakeState.WAKING
        )

        # Dropped, never cancelled from this loop; a new restore runs here.
        assert wake_module._restore_tasks.get(JOB_ID) is not foreign
        assert not foreign.done()
        await restores_ended()
        restorer.restore.assert_awaited_once_with(WorkspaceOwner.job(JOB_ID))
        assert JOB_ID not in wake_module._restore_tasks
    finally:
        wake_module._restore_tasks.pop(JOB_ID, None)
        asyncio.run_coroutine_threadsafe(cancel(foreign), other).result(5)
        other.call_soon_threadsafe(other.stop)
        runner.join(5)
        other.close()


@pytest.mark.asyncio
async def test_cancel_background_restores_ends_them(writes, monkeypatch, caplog):
    caplog.set_level(logging.WARNING, logger=wake_module.__name__)
    monkeypatch.setattr(wake_module, "CANCEL_WAIT_SECONDS", 0.2)
    other_id = str(uuid4())
    rows = {
        JOB_ID: job(ws=workspace("ready", marker=True)),
        other_id: {**job(ws=workspace("suspended", marker=True)), "id": other_id},
    }

    class Store:
        async def get_job(self, job_id):
            return copy.deepcopy(rows[str(job_id)])

    cancelled, stubborn_release = [], asyncio.Event()

    async def restore(owner):
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.append(owner.id)
            if owner.id != other_id:
                raise
        # This one ignores its cancellation until it is let go.
        await stubborn_release.wait()
        return False

    restorer = suspension(AsyncMock(side_effect=restore))
    deps = WakeDependencies(store=Store(), workspace_suspension=restorer)
    for job_id in rows:
        assert await wake_job_workspace(job_id, dependencies=deps) == WakeResult(
            WakeState.WAKING
        )
    await asyncio.sleep(0)
    tasks = dict(wake_module._restore_tasks)
    assert set(tasks) == set(rows)

    async with asyncio.timeout(2):
        await wake_module.cancel_background_restores()

    assert sorted(cancelled) == sorted(rows)
    assert tasks[JOB_ID].cancelled()
    assert JOB_ID not in wake_module._restore_tasks
    # The one that ignored its cancellation was waited for a short while only.
    assert not tasks[other_id].done()
    [warning] = [r for r in caplog.records if r.name == wake_module.__name__]
    assert "did not end within" in warning.getMessage()
    assert other_id in warning.getMessage()
    stubborn_release.set()
    assert await asyncio.wait_for(tasks[other_id], 5) is False

    # A restore cancelled at shutdown counts no attempt.
    writes.attempt.assert_not_awaited()

    # Nothing left: a second call returns at once.
    async with asyncio.timeout(1):
        await wake_module.cancel_background_restores()
