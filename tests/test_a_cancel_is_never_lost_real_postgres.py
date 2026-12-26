"""A Job that is cancelled while another control still runs stays cancelled.

On real PostgreSQL, with completion commands off, as the chart has them.
"""
# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

import json
from uuid import uuid4

import pytest
from fastapi import HTTPException

from tests import test_container_recovery_retention_real_postgres as retention
from tests.test_job_control_operations import _completion_control, _operations

pg_dsn = retention.pg_dsn
_schema_applied = retention._schema_applied
db = retention.db


async def _job(db, status, freeze):
    job_id = str(uuid4())
    await db.execute(
        "INSERT INTO jobs(id,description,status,execution_lane,freeze_data) "
        "VALUES($1::uuid,'a job',$2,'pinned',$3::jsonb)",
        job_id,
        status,
        json.dumps(freeze),
    )
    return job_id


def _cancels(db, job_id, then=None):
    """What the control waits for. A person cancels the Job in that time."""

    async def wait(*_args, **_terms):
        assert await db.cancel_job(job_id)
        return then

    return wait


@pytest.mark.asyncio
async def test_a_cancel_during_a_resume_without_a_vm_stays(db, tmp_path):
    job_id = await _job(
        db, "paused", {"freeze_type": "vm_upgrade_required", "command": "sudo id"}
    )
    control = _completion_control()
    control.guard.side_effect = _cancels(db, job_id)
    controls = _operations(tmp_path, store=db, completion_control=control)

    with pytest.raises(HTTPException) as refused:
        await controls.resume_job_without_vm_internal(job_id)
    assert refused.value.status_code == 409
    assert (await db.get_job(job_id))["status"] == "cancelled"
    controls.dependencies.trigger_dispatch.assert_not_called()
