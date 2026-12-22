"""``GET /api/jobs/{id}/result`` at the mounted boundary, and its fixtures.

The router runs on a bare application with the production dependency shape and
a forge in memory (``tests/_job_result_fakes.py``). The two answers are the
committed ``cockpit/src/app/core/models/fixtures/job-result.json`` and
``job-result-problem.json``, which the Cockpit's specs read as the wire
contract: change them only together with this test (regenerate with
``UPDATE_JOB_RESULT_FIXTURE=1``, and let the fixtures' diff carry the change in
review).
"""

from __future__ import annotations

import json
import os
from pathlib import Path

import httpx
import pytest
from fastapi import HTTPException

from orchestrator.routers import job_artifacts as routes
from orchestrator.services import job_artifacts, job_evidence, job_result
from tests._job_result_fakes import (
    APPROVED_ROUNDS,
    FILES,
    JOB_ID,
    STORE,
    FakeForge,
    approved,
    completed_job,
    completion,
    problem_scene,
)
from tests._mounted_router import mount_router

FIXTURES = Path(__file__).resolve().parents[1] / "cockpit/src/app/core/models/fixtures"
UPDATE = os.environ.get("UPDATE_JOB_RESULT_FIXTURE") == "1"
RESULT = f"/api/jobs/{JOB_ID}/result"


def application(job, forge, *, denied=False):
    async def require_job_access(request, store, job_id):
        if denied:
            raise HTTPException(status_code=403, detail="synthetic refusal")
        return {"id": "user"}, job

    async def resolve_job_repo(job_id):
        raise AssertionError("the result resolves its repository from the job row")

    return mount_router(
        routes.router,
        factories={
            "job_artifacts_dependencies_factory": lambda: (
                routes.JobArtifactDependencies(
                    store=STORE,
                    artifacts=job_artifacts.JobArtifactDependencies(
                        store=STORE,
                        forge=forge,
                        resolve_job_repo=resolve_job_repo,
                        evidence=job_evidence,
                        results=job_result,
                    ),
                    require_job_access=require_job_access,
                )
            )
        },
    )


async def get(app, path):
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://result.test"
    ) as client:
        return await client.get(path)


async def ready_job():
    forge = FakeForge(dict(FILES))
    job = await completed_job(
        completion(), forge, context={"verification_rounds": APPROVED_ROUNDS}
    )
    return job, forge


async def problem_job():
    payload, files, context = problem_scene()
    forge = FakeForge(files)
    return await completed_job(payload, forge, context=context), forge


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("scene", "name"),
    [(ready_job, "job-result.json"), (problem_job, "job-result-problem.json")],
)
async def test_the_answer_is_the_committed_cockpit_fixture(scene, name):
    job, forge = await scene()

    response = await get(application(job, forge), RESULT)

    assert response.status_code == 200, response.text
    fixture = FIXTURES / name
    if UPDATE:
        fixture.write_text(
            json.dumps(response.json(), indent=2, ensure_ascii=False) + "\n"
        )
    assert response.json() == json.loads(fixture.read_text()), (
        "The job result's wire changed. If that is deliberate, regenerate with "
        "UPDATE_JOB_RESULT_FIXTURE=1 and update the Cockpit with it."
    )


def test_the_fixtures_show_every_case_the_page_has_to_draw():
    ready = json.loads((FIXTURES / "job-result.json").read_text())
    problem = json.loads((FIXTURES / "job-result-problem.json").read_text())

    assert ready["verdict"] == {"state": "ready", "reasons": []}
    assert {item["status"] for item in ready["deliverables"]} == {"found"}
    assert len(ready["deliverables"]) == 3
    pictures = [item for item in ready["evidence"] if item["kind"] == "screenshot"]
    assert len(pictures) == 6
    assert [item["origin"] for item in pictures].count("collected") == 1
    assert ready["review"] == {"state": "approved", "rounds": 2, "open_findings": []}

    assert problem["verdict"]["state"] == "problem"
    assert [reason["code"] for reason in problem["verdict"]["reasons"]] == [
        "deliverable_missing",
        "check_failed",
        "review_blocking",
        "evidence_unavailable",
        "review_findings",
        "agent_unsure",
    ]
    assert {check["status"] for check in problem["checks"]} == (
        job_evidence.CHECK_STATUSES
    )
    assert {item["blocking"] for item in problem["review"]["open_findings"]} == {
        True,
        False,
    }
    for answer in (ready, problem):
        ids = {item["id"] for item in answer["evidence"]}
        assert all(set(check["evidence_ids"]) <= ids for check in answer["checks"])


@pytest.mark.asyncio
@pytest.mark.parametrize("scene", [ready_job, problem_job])
async def test_approval_changes_nothing_about_the_result(scene):
    """Approval clears ``freeze_data``; the recorded report carries the rest."""
    job, forge = await scene()

    before = await get(application(job, forge), RESULT)
    after = await get(application(approved(job), forge), RESULT)

    assert after.status_code == 200, after.text
    assert (before.json()["job_status"], after.json()["job_status"]) == (
        "pending_review",
        "completed",
    )
    assert {**after.json(), "job_status": "pending_review"} == before.json()


@pytest.mark.asyncio
@pytest.mark.parametrize("path", [RESULT, f"{RESULT}/items/ev_01a7c4e19b30/content"])
async def test_access_is_decided_before_anything_is_read(path):
    job, forge = await ready_job()
    forge.reads.clear()
    forge.listings.clear()

    response = await get(application(job, forge, denied=True), path)

    assert response.status_code == 403
    assert forge.reads == forge.listings == []
