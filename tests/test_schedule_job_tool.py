"""The agents' side of planned jobs: schedule_job, list_jobs, cancel_job.

The real handlers and the real client against scripted HTTP answers.
"""

import json
from uuid import uuid4

import httpx
import pytest

from shared.orch_surface.client import AsyncCockpitClient
from shared.orch_surface.jobs import CallerCtx, get_descriptor
from shared.orch_surface.jobs.control import cancel_job, schedule_job
from shared.orch_surface.jobs.inspection import list_jobs

PROJECT, THREAD, USER = (str(uuid4()) for _ in range(3))
SESSION = CallerCtx(
    kind="session", user_id=USER, lineage_project_id=PROJECT, thread_id=THREAD
)
ROW = {
    "id": str(uuid4()),
    "state": "planned",
    "start_at": "2027-01-15T14:00:00+00:00",
    "timezone": "Europe/Berlin",
    "description": "Check the\nbuild " + "again " * 40,
    "status_text": None,
    "delayed": False,
    "message": "Runs once on Friday, 15 January 2027 at 15:00.",
}


class Server:
    """Answers by method and path; keeps what was sent."""

    def __init__(self):
        self.answers, self.sent = {}, []

    def on(self, method, path, status=200, body=None):
        self.answers[(method, path)] = (status, body)

    def __call__(self, request):
        body = json.loads(request.content) if request.content else None
        self.sent.append((request.method, request.url.path, body))
        status, answer = self.answers.get(
            (request.method, request.url.path), (404, {"detail": "not found"})
        )
        return httpx.Response(status, json=answer, request=request)


@pytest.fixture
def server():
    return Server()


@pytest.fixture
def client(server):
    built = AsyncCockpitClient("http://orchestrator")
    built._client = httpx.AsyncClient(
        transport=httpx.MockTransport(server), base_url="http://orchestrator"
    )
    return built


@pytest.mark.asyncio
class TestPlanning:
    async def test_sends_what_was_said_and_nothing_else(self, client, server):
        server.on("POST", "/api/scheduled-jobs", body=ROW)
        text = await schedule_job(
            client, SESSION, "Check the build", start_at="2027-01-15T15:00"
        )
        assert text == f"Planned. {ROW['message']}\nPlanned job ID: {ROW['id']}"
        [(_, _, body)] = server.sent
        assert body.pop("idempotency_key")
        assert body == {
            "start_at": "2027-01-15T15:00",
            "request": {
                "description": "Check the build",
                "use_datasource_defaults": True,
                "project_id": PROJECT,
                "user_id": USER,
                "thread_id": THREAD,
            },
        }

    async def test_the_report_can_be_declined(self, client, server):
        server.on("POST", "/api/scheduled-jobs", body=ROW)
        await schedule_job(client, SESSION, "x", start_in="3h", report_back=False)
        assert server.sent[0][2]["request"]["wake_on_complete"] is False

    async def test_as_itself_is_said_beside_the_request(self, client, server):
        server.on("POST", "/api/scheduled-jobs", body=ROW)
        await schedule_job(client, SESSION, "x", start_in="3h", as_me=True)
        body = server.sent[0][2]
        assert body["as_me"] is True
        assert "as_me" not in body["request"] and "memory" not in body["request"]

    async def test_a_job_names_no_session_and_stays_in_its_project(
        self, client, server
    ):
        server.on("POST", "/api/scheduled-jobs", body=ROW)
        job = CallerCtx(
            kind="job", user_id=USER, lineage_project_id=PROJECT, thread_id=THREAD
        )
        refused = await schedule_job(
            client, job, "x", start_in="3h", project_id=str(uuid4())
        )
        assert refused.startswith("Not planned:") and server.sent == []
        await schedule_job(client, job, "x", start_in="3h")
        assert "thread_id" not in server.sent[0][2]["request"]

    @pytest.mark.parametrize(
        "status, detail, said",
        [
            (422, "Not planned: say which time zone.", "say which time zone."),
            (403, "Project role 'editor' required", "Project role 'editor' required"),
            (409, {"code": "c", "message": "Archived."}, "Archived. (c)"),
        ],
    )
    async def test_a_refusal_begins_the_same_way(
        self, client, server, status, detail, said
    ):
        server.on("POST", "/api/scheduled-jobs", status, {"detail": detail})
        answer = await schedule_job(client, SESSION, "x", start_in="3h")
        assert answer == f"Not planned: {said}"

    async def test_a_repeated_request_that_has_started_since(self, client, server):
        message = "It already started, as job 1234."
        started = {**ROW, "state": "started", "message": message}
        server.on("POST", "/api/scheduled-jobs", body=started)
        answer = await schedule_job(client, SESSION, "x", start_in="1m")
        assert answer == f"{message}\nPlanned job ID: {ROW['id']}"

    async def test_an_expert_has_it_only_by_name(self):
        described = get_descriptor("schedule_job")
        assert described.grant == "explicit"
        assert described.caller_defaults == {"mcp"}


@pytest.mark.asyncio
class TestTheList:
    async def test_planned_ones_come_first(self, client, server):
        server.on("GET", "/api/jobs", body={"jobs": [], "total": 0})
        failed = {**ROW, "state": "failed", "status_text": "The project is archived."}
        server.on(
            "GET",
            "/api/scheduled-jobs",
            body={"scheduled_jobs": [ROW, failed], "has_more": False},
        )
        text = await list_jobs(client, SESSION)
        lines = text.splitlines()
        assert lines[1].startswith(
            f"- {ROW['id']} | Friday, 15 January 2027 at 15:00 (Europe/Berlin, UTC+1)"
            " | Check the build again"
        )
        assert lines[1].endswith("…")
        assert lines[2].endswith("DID NOT START: The project is archived.")
        assert "No jobs" in text

    async def test_who_starts_and_why_it_waits(self, client, server):
        text = "It waits: the officer is on hold."
        shown = [
            {
                **ROW,
                "description": None,
                "officer": "jarvis",
                "delayed": True,
                "waits_for": "on_hold",
                "status_text": text,
            },
            {**ROW, "description": "Ring them", "memory_name": "Anna"},
        ]
        server.on(
            "GET",
            "/api/scheduled-jobs",
            body={"scheduled_jobs": shown, "has_more": False},
        )
        lines = (await list_jobs(client, SESSION, status="planned")).splitlines()
        assert lines[1].endswith(
            f"| what is due then | run of the officer jarvis | {text}"
        )
        assert lines[2].endswith("| Ring them | with the memory Anna")

    async def test_only_planned_ones(self, client, server):
        server.on(
            "GET", "/api/scheduled-jobs", body={"scheduled_jobs": [], "has_more": False}
        )
        assert await list_jobs(client, SESSION, status="planned") == "No planned jobs."
        assert [path for _, path, _ in server.sent] == ["/api/scheduled-jobs"]

    async def test_a_cut_list_says_so(self, client, server):
        body = {"scheduled_jobs": [ROW], "has_more": True}
        server.on("GET", "/api/scheduled-jobs", body=body)
        text = await list_jobs(client, SESSION, status="planned", limit=1)
        assert "only the next 1; more are planned" in text.splitlines()[-1]

    async def test_a_filter_leaves_them_out(self, client, server):
        server.on("GET", "/api/jobs", body={"jobs": [], "total": 0})
        await list_jobs(client, SESSION, status="failed")
        await list_jobs(client, SESSION, search="x")
        assert {path for _, path, _ in server.sent} == {"/api/jobs"}

    async def test_trouble_with_them_does_not_hide_the_jobs(self, client, server):
        server.on("GET", "/api/jobs", body={"jobs": [], "total": 0})
        server.on("GET", "/api/scheduled-jobs", 500, {"detail": "x"})
        text = await list_jobs(client, SESSION)
        assert text.startswith("Planned jobs could not be read") and "No jobs" in text

    async def test_an_older_orchestrator_has_none(self, client, server):
        server.on("GET", "/api/jobs", body={"jobs": [], "total": 0})
        assert (await list_jobs(client, SESSION)).startswith("No jobs")


@pytest.mark.asyncio
class TestCancelling:
    async def test_takes_the_id_of_a_planned_one(self, client, server):
        server.on("DELETE", f"/api/scheduled-jobs/{ROW['id']}", body=ROW)
        text = await cancel_job(client, SESSION, ROW["id"])
        assert text == f"Planned job {ROW['id']} is cancelled. It will not start."

    async def test_and_the_start_of_its_id(self, client, server):
        server.on(
            "GET",
            "/api/scheduled-jobs",
            body={"scheduled_jobs": [ROW], "has_more": False},
        )
        server.on("DELETE", f"/api/scheduled-jobs/{ROW['id']}", body=ROW)
        assert "is cancelled" in await cancel_job(client, SESSION, ROW["id"][:8])

    async def test_too_late_names_the_job(self, client, server):
        server.on(
            "DELETE",
            f"/api/scheduled-jobs/{ROW['id']}",
            409,
            {"detail": {"code": "already_started", "message": "It started as job 7."}},
        )
        text = await cancel_job(client, SESSION, ROW["id"])
        assert "It started as job 7." in text

    async def test_an_unknown_id_is_an_unknown_job(self, client, server):
        text = await cancel_job(client, SESSION, str(uuid4()))
        assert text.startswith("Action 'cancel' failed for job")
