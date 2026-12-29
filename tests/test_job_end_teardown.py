"""The background teardown that Approve and the diff review start.

No database and no provisioner: the predicate reads a job row, and the start
is driven with teardowns that wait, return or raise.
"""

from __future__ import annotations

import asyncio
import json
import logging

import pytest

from orchestrator.services.job_end_teardown import (
    job_end_teardown_due,
    start_job_end_teardown,
    start_reviewed_job_teardown,
)

JOB_ID = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
TEARDOWN_LOGGER = "orchestrator.services.job_end_teardown"


def _job(*, lane="pinned", workspace=None, context=None, **extra):
    if context is None:
        context = {
            "workspace_container": (
                {"provisioner": "k8s", "status": "ready"}
                if workspace is None
                else workspace
            )
        }
    return {"id": JOB_ID, "execution_lane": lane, "context": context, **extra}


@pytest.mark.parametrize(
    ("job", "due"),
    [
        pytest.param(_job(), True, id="pinned-ready-k8s"),
        pytest.param(
            _job(
                context=json.dumps(
                    {"workspace_container": {"provisioner": "k8s", "status": "ready"}}
                )
            ),
            True,
            id="context-as-json-string",
        ),
        pytest.param(_job(lane="stateless"), True, id="stateless-ready-k8s"),
        pytest.param(
            _job(config_override={"workspace": {"backend": "vm"}}),
            False,
            id="vm-job",
        ),
        *(
            pytest.param(
                _job(workspace={"provisioner": "k8s", "status": status}),
                False,
                id=f"status-{status}",
            )
            for status in ("suspended", "deleted", "deleting", "released")
        ),
        pytest.param(
            _job(workspace={"provisioner": "k8s"}), False, id="status-missing"
        ),
        pytest.param(
            _job(workspace={"provisioner": "docker", "status": "ready"}),
            False,
            id="docker-provisioner",
        ),
        pytest.param(_job(context={}), False, id="no-workspace-container"),
    ],
)
def test_job_end_teardown_is_due_only_for_a_live_kubernetes_job(job, due):
    assert job_end_teardown_due(job) is due


@pytest.mark.asyncio
async def test_the_teardown_is_started_once_and_not_awaited():
    calls: list[str] = []
    release = asyncio.Event()

    async def teardown(job_id):
        calls.append(job_id)
        await release.wait()
        return ["k8s workspace released"]

    task = start_job_end_teardown(JOB_ID, _job(), teardown, source="approve")

    assert isinstance(task, asyncio.Task)
    assert not task.done()
    await asyncio.sleep(0)
    assert calls == [JOB_ID]
    assert not task.done()

    release.set()
    assert await asyncio.wait_for(task, 1) == ["k8s workspace released"]
    assert calls == [JOB_ID]


@pytest.mark.asyncio
async def test_a_failing_teardown_is_logged(caplog):
    async def teardown(_job_id):
        raise RuntimeError("Kubernetes workspace exact teardown is incomplete")

    with caplog.at_level(logging.WARNING, logger=TEARDOWN_LOGGER):
        task = start_job_end_teardown(JOB_ID, _job(), teardown, source="diff_reject")
        with pytest.raises(RuntimeError):
            await asyncio.wait_for(task, 1)
        # The done callback runs on the loop's next turn.
        await asyncio.sleep(0)

    warnings = [
        record
        for record in caplog.records
        if record.name == TEARDOWN_LOGGER and record.levelno == logging.WARNING
    ]
    assert [record.getMessage() for record in warnings] == [
        f"Job-end teardown of job {JOB_ID} after diff_reject failed: "
        "Kubernetes workspace exact teardown is incomplete"
    ]
    # The traceback goes with the line.
    (record,) = warnings
    assert record.exc_info is not None
    assert isinstance(record.exc_info[1], RuntimeError)


@pytest.mark.asyncio
async def test_a_start_that_raises_is_logged_and_never_raises(monkeypatch, caplog):
    """The job's end is already committed: a raise in the start (here the
    predicate) must not turn the answer into an error."""
    from orchestrator.services import job_end_teardown

    def unusual(_job):
        raise ValueError("unusual context")

    monkeypatch.setattr(job_end_teardown, "job_needs_vm", unusual)
    calls: list[str] = []

    async def teardown(job_id):
        calls.append(job_id)
        return []

    with caplog.at_level(logging.WARNING, logger=TEARDOWN_LOGGER):
        assert start_job_end_teardown(JOB_ID, _job(), teardown, source="approve") is (
            None
        )
    await asyncio.sleep(0)

    assert calls == []
    warnings = [
        record
        for record in caplog.records
        if record.name == TEARDOWN_LOGGER and record.levelno == logging.WARNING
    ]
    assert [record.getMessage() for record in warnings] == [
        f"Job-end teardown of job {JOB_ID} after approve could not be started"
    ]
    (record,) = warnings
    assert record.exc_info is not None
    assert isinstance(record.exc_info[1], ValueError)


@pytest.mark.asyncio
async def test_no_teardown_dependency_starts_nothing():
    assert start_job_end_teardown(JOB_ID, _job(), None, source="approve") is None


@pytest.mark.asyncio
async def test_a_job_that_is_not_due_starts_nothing():
    calls: list[str] = []

    async def teardown(job_id):
        calls.append(job_id)
        return []

    assert (
        start_job_end_teardown(JOB_ID, _job(context={}), teardown, source="diff_accept")
        is None
    )
    await asyncio.sleep(0)
    assert calls == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("now", "torn_down"),
    [
        ("completed", [JOB_ID]),
        ("pending_review", []),
        # Resumed since the report.
        ("processing", []),
        (None, []),
    ],
)
async def test_a_job_that_a_report_completed_is_torn_down(now, torn_down):
    calls = []

    class Store:
        async def get_job(self, job_id):
            assert job_id == JOB_ID
            return None if now is None else _job(status=now)

    async def teardown(job_id):
        calls.append(job_id)
        return []

    task = await start_reviewed_job_teardown(Store(), JOB_ID, teardown)

    if task is not None:
        await task
    assert calls == torn_down
