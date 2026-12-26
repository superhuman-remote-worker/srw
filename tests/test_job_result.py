"""The job result: the verdict from facts, deliverables from one listing, and
the bytes behind an ID (knowledge-base/knowledge/features/job_result_page.md).
"""

from __future__ import annotations

import itertools
import time
from types import SimpleNamespace

import pytest
from fastapi import HTTPException

from orchestrator.services import job_repo_reads, job_result
from orchestrator.services.job_artifacts import ItemUnavailable
from orchestrator.services.job_result import (
    RepositoryTree,
    build_job_result,
    deliverable_id,
    describe_deliverable,
    judge,
    named_deliverables,
    open_result_item,
)
from tests._job_result_fakes import (
    HEAD,
    JOB_ID,
    STORE,
    FakeForge,
    approved,
    completed_job,
    critic_round,
    job_row,
    png,
)
from tests.test_job_result_wire import RESULT, application, get

SECRET = "ghp_" + "a1B2" * 9
CLAIM = {
    "status": "pending_review",
    "freeze_type": "job_complete",
    "timestamp": "2026-12-22T14:09:58",
    "head_commit": HEAD,
    "summary": "done",
    "deliverables": ["output/report.md"],
    "confidence": 0.9,
}
REPORT = {"output/report.md": b"# Report\n"}


def codes(verdict) -> list[str]:
    return [reason["code"] for reason in verdict["reasons"]]


async def result(job, forge, store=STORE):
    return await build_job_result(job, store=store, forge=forge)


def facts(**overrides):
    return {
        "deliverables": [{"status": "found", "reason": None}],
        "evidence": [],
        "checks": [],
        "review": None,
        "unsure": False,
        **overrides,
    }


class TestVerdict:
    @pytest.mark.parametrize(
        ("change", "state", "reasons"),
        [
            ({}, "ready", []),
            (
                {"deliverables": [{"status": "missing", "reason": None}] * 2},
                "problem",
                [("deliverable_missing", 2)],
            ),
            (
                {"deliverables": [{"status": "empty", "reason": None}]},
                "problem",
                [("deliverable_empty", 1)],
            ),
            ({"checks": [{"status": "failed"}]}, "problem", [("check_failed", 1)]),
            ({"checks": [{"status": "not_checked"}]}, "ready", []),
            (
                {
                    "deliverables": [
                        {"status": "not_checked", "reason": reason}
                        for reason in (
                            "in_repository",
                            "knowledge_note",
                            "pull_request",
                            "storage_unavailable",
                        )
                    ]
                },
                "look",
                [("deliverable_unchecked", 1)],
            ),
            (
                {"evidence": [{"status": "unavailable"}, {"status": "available"}]},
                "look",
                [("evidence_unavailable", 1)],
            ),
            ({"unsure": True}, "look", [("agent_unsure", 1)]),
            ({"gave_up": True, "unsure": True}, "problem", [("could_not_do", 1)]),
            ({"deliverables": []}, "look", [("nothing_to_check", 1)]),
            ({"deliverables": [], "has_pull_request": True}, "ready", []),
            ({"deliverables": [], "checks": [{"status": "passed"}]}, "ready", []),
            (
                {
                    "review": {
                        "state": "returned",
                        "open_findings": [{"blocking": True}, {"blocking": False}],
                    }
                },
                "problem",
                [("review_blocking", 1), ("review_findings", 1)],
            ),
            (
                {
                    "review": {
                        "state": "approved",
                        "open_findings": [{"blocking": False}],
                    }
                },
                "look",
                [("review_findings", 1)],
            ),
            (
                {"review": {"state": "returned", "open_findings": []}},
                "look",
                [("review_findings", 0)],
            ),
            ({"review": {"state": "approved", "open_findings": []}}, "ready", []),
        ],
    )
    def test_the_state_follows_from_the_facts(self, change, state, reasons):
        assert judge(**facts(**change)) == {
            "state": state,
            "reasons": [{"code": code, "count": n} for code, n in reasons],
        }

    def test_the_reasons_come_strongest_first(self):
        verdict = judge(
            deliverables=[
                {"status": "not_checked", "reason": "storage_unavailable"},
                {"status": "empty", "reason": None},
                {"status": "missing", "reason": None},
            ],
            evidence=[{"status": "unavailable"}],
            checks=[{"status": "failed"}],
            review={
                "state": "returned",
                "open_findings": [{"blocking": False}, {"blocking": True}],
            },
            unsure=True,
        )
        assert codes(verdict) == [
            "deliverable_missing",
            "deliverable_empty",
            "check_failed",
            "review_blocking",
            "deliverable_unchecked",
            "evidence_unavailable",
            "review_findings",
            "agent_unsure",
        ]

    @pytest.mark.parametrize(
        ("estimate", "unsure"),
        [
            (0, True),
            (0.5, True),
            ("0.3", True),
            (0.51, False),
            (1.0, False),
            (None, False),
            (False, False),
            ("high", False),
            (float("nan"), False),
        ],
    )
    def test_the_agents_estimate_only_counts_against(self, estimate, unsure):
        assert job_result.agent_is_unsure(estimate) is unsure


TREE = RepositoryTree(
    [
        {"path": "output", "type": "tree"},
        {"path": "output/report.md", "type": "blob", "size": 1234},
        {"path": "output/empty.md", "type": "blob", "size": 0},
        {"path": "output/site/index.html", "type": "blob", "size": 10},
        {"path": "output/site/a/b.css", "type": "blob", "size": 5},
        {"path": "output/kept/.gitkeep", "type": "blob", "size": 0},
        {"path": "repo/docs/guide.md", "type": "blob", "size": 7},
        {"path": "output/huge.mp4", "type": "blob", "size": 26 * 1024 * 1024},
        {"path": "output/long.log", "type": "blob", "size": 3 * 1024 * 1024},
        {"path": "output/link.md", "type": "blob", "mode": "120000", "size": 9},
        {"path": "output/links/a", "type": "blob", "mode": "120000", "size": 9},
        {"path": "output/mixed/a", "type": "blob", "mode": "120000", "size": 9},
        {"path": "output/mixed/b", "type": "blob", "mode": "100644", "size": 9},
        # Next to "output/site" in the order of the names, and not in it.
        {"path": "output/site-old/x", "type": "blob", "size": 100},
        {"path": "output/site.zip", "type": "blob", "size": 100},
    ]
)


def described(raw, tree=TREE):
    ((path, canonical, required),) = named_deliverables([raw], [])
    return describe_deliverable(path, canonical, required, tree)


class TestDeliverables:
    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            (
                "./output/report.md",
                {
                    "path": "output/report.md",
                    "name": "report.md",
                    "type": "file",
                    "status": "found",
                    "media_type": "text/markdown",
                    "byte_size": 1234,
                    "preview": "markdown",
                },
            ),
            ("output/empty.md", {"status": "empty", "byte_size": 0, "preview": None}),
            ("output/none.md", {"status": "missing", "reason": None, "preview": None}),
            (
                "output/site/",
                {
                    "path": "output/site",
                    "name": "site",
                    "type": "folder",
                    "status": "found",
                    "file_count": 2,
                    "byte_size": 15,
                    "preview": None,
                },
            ),
            ("output/kept", {"type": "folder", "status": "empty", "file_count": 0}),
            ("docs/guide.md", {"status": "found", "byte_size": 7}),
            # Found, but no larger than this is served: the page must not offer it.
            (
                "output/huge.mp4",
                {"status": "found", "reason": "too_large", "preview": None},
            ),
            ("output/long.log", {"status": "found", "reason": None, "preview": None}),
            # A link's content is a path of the worker's choosing.
            ("output/link.md", {"status": "missing", "byte_size": None}),
            ("output/links", {"type": "file", "status": "missing"}),
            ("output/mixed", {"type": "folder", "status": "found", "file_count": 1}),
            (
                "repos/shop/src/app.py",
                {
                    "type": "repository_file",
                    "status": "not_checked",
                    "reason": "in_repository",
                },
            ),
            (
                "kb:pricing-notes",
                {
                    "name": "pricing-notes",
                    "type": "note",
                    "status": "not_checked",
                    "reason": "knowledge_note",
                },
            ),
            (
                "pr:Acme/Shop",
                {
                    "name": "acme/shop",
                    "type": "pull_request",
                    "status": "not_checked",
                    "reason": "pull_request",
                },
            ),
            (
                "https://github.com/acme/shop/pull/42",
                {"type": "pull_request", "status": "not_checked"},
            ),
            ("../../etc/passwd", {"type": "file", "status": "missing"}),
        ],
    )
    def test_one_listing_answers_for_every_kind(self, raw, expected):
        item = described(raw)

        assert {key: item[key] for key in expected} == expected
        assert item["id"] == deliverable_id(item["path"])

    def test_without_a_listing_a_file_is_unchecked_not_missing(self):
        item = described("output/report.md", tree=None)
        assert (item["status"], item["reason"]) == (
            "not_checked",
            "storage_unavailable",
        )
        # The kinds that never came from this repository keep their own reason.
        assert described("kb:note", tree=None)["reason"] == "knowledge_note"

    def test_a_required_file_the_agent_left_out_is_listed(self):
        assert named_deliverables(
            ["output/a.md", "./output/a.md", " ", 7], ["output/a.md", "output/b.md"]
        ) == [
            ("output/a.md", "output/a.md", True),
            ("output/b.md", "output/b.md", True),
        ]

    def test_a_large_repository_does_not_slow_the_lookup_down(self):
        listing = [
            {"path": f"node_modules/p{i % 500}/f{i}.js", "type": "blob", "size": 1}
            for i in range(100_000)
        ]
        tree = RepositoryTree(listing)
        began = time.perf_counter()
        items = [described(f"output/missing{i}.md", tree) for i in range(200)]
        # Scanning every file for every item took over two seconds.
        assert time.perf_counter() - began < 0.5
        assert {item["status"] for item in items} == {"missing"}
        assert described("node_modules/p1", tree)["file_count"] == 200

    def test_the_id_is_the_one_in_the_contract(self):
        import hashlib

        path = "output/report.md"
        digest = hashlib.sha256(path.encode()).hexdigest()
        assert deliverable_id(path) == f"dl_{digest[:16]}"


class TestWhereTheClaimLives:
    """The payload moves as a job goes through its states."""

    @pytest.mark.asyncio
    async def test_a_job_that_never_completed_has_no_result(self):
        forge = FakeForge(dict(REPORT))
        for freeze in (
            None,
            {"freeze_type": "phase_boundary", "summary": "phase 1"},
            {"freeze_type": "verdict", "status": "completed", "verdict": "approved"},
            {},
            {"freeze_type": "vm_upgrade_required", "command": "sudo x"},
        ):
            assert await result(job_row(freeze), forge) is None

    @pytest.mark.asyncio
    async def test_a_job_that_completed_without_review(self):
        """``autonomy: full`` writes no freeze type, and keeps the column."""
        payload = {**CLAIM, "status": "job_completed"}
        del payload["freeze_type"]
        forge = FakeForge(dict(REPORT))
        job = await completed_job(payload, forge, status="completed")

        answer = await result(job, forge)

        assert answer["verdict"] == {"state": "ready", "reasons": []}

    @pytest.mark.asyncio
    async def test_a_claim_that_says_nothing_is_still_a_claim(self):
        """An empty hand-in has to be seen, not answered with "no result"."""
        forge = FakeForge({})
        job = await completed_job({"freeze_type": "job_complete"}, forge)

        answer = await result(job, forge)

        assert answer["summary"] is None
        assert codes(answer["verdict"]) == ["nothing_to_check"]

    @pytest.mark.asyncio
    async def test_the_approved_round_wins_over_the_round_before(self):
        """A resume stashes round 1, approval clears round 2: what is left of
        round 2 is the recorded report."""
        forge = FakeForge(dict(REPORT))
        job = await completed_job(
            {**CLAIM, "summary": "round 2", "confidence": 0.9},
            forge,
            context={
                "last_freeze_data": {**CLAIM, "summary": "round 1", "confidence": 0.1}
            },
        )

        answer = await result(approved(job), forge)

        assert answer["summary"] == "round 2"
        assert answer["verdict"]["state"] == "ready"

    @pytest.mark.asyncio
    async def test_a_second_round_that_says_nothing_replaces_the_first(self):
        """Only a failed check: that is what was approved, not round 1."""
        forge = FakeForge(dict(REPORT))
        job = await completed_job(
            {
                "freeze_type": "job_complete",
                "head_commit": HEAD,
                "summary": "",
                "deliverables": [],
                "checks": [{"title": "build", "status": "failed"}],
            },
            forge,
            context={"last_freeze_data": CLAIM},
        )

        for row in (job, approved(job)):
            answer = await result(row, forge)
            assert answer["summary"] is None
            assert codes(answer["verdict"]) == ["check_failed"]

    @pytest.mark.asyncio
    async def test_an_empty_claim_survives_its_approval(self):
        forge = FakeForge({})
        job = await completed_job({"freeze_type": "job_complete"}, forge)
        answer = await result(approved(job), forge)
        assert codes(answer["verdict"]) == ["nothing_to_check"]

    @pytest.mark.asyncio
    async def test_a_job_that_could_not_do_its_task_is_a_problem(self):
        forge = FakeForge(dict(REPORT))
        claim = {**CLAIM, "task_status": "could_not_do", "confidence": 0.1}
        job = await completed_job(claim, forge)
        for row in (job, approved(job)):
            answer = await result(row, forge)
            assert answer["verdict"]["state"] == "problem"
            assert answer["verdict"]["reasons"] == [
                {"code": "could_not_do", "count": 1}
            ]

    @pytest.mark.asyncio
    async def test_a_job_that_was_sent_back_keeps_its_last_result(self):
        forge = FakeForge(dict(REPORT))
        job = job_row(None, status="processing", context={"last_freeze_data": CLAIM})
        answer = await result(job, forge)
        assert answer["summary"] == "done"
        # The agent writes UTC without saying so.
        assert answer["recorded_at"] == "2026-12-22T14:09:58+00:00"
        assert answer["job_status"] == "processing"

    @pytest.mark.asyncio
    async def test_a_job_approved_before_reports_were_recorded(self):
        forge = FakeForge(dict(REPORT))
        forge.json_files["output/job_completion.json"] = {
            **CLAIM,
            "status": "job_completed",
        }
        job = job_row(None, status="completed")

        answer = await result(job, forge)

        assert answer["summary"] == "done"
        assert answer["revision"] == HEAD
        assert answer["deliverables"][0]["status"] == "found"
        assert await result({**job, "status": "processing"}, forge) is None

    @pytest.mark.asyncio
    async def test_columns_that_arrive_as_json_text(self):
        import json

        forge = FakeForge(dict(REPORT))
        job = await completed_job(CLAIM, forge)
        text = {
            **job,
            "context": json.dumps(job["context"]),
            "freeze_data": json.dumps(job["freeze_data"]),
        }
        assert await result(text, forge) == await result(job, forge)


class TestReadingTheRepository:
    @pytest.mark.asyncio
    async def test_the_completion_commit_is_listed_once(self):
        forge = FakeForge({**REPORT, "output/b.md": b"b"})
        job = await completed_job(
            {**CLAIM, "deliverables": ["output/report.md", "output/b.md"]}, forge
        )
        forge.listings.clear()
        forge.reads.clear()

        await result(job, forge)

        assert (forge.listings, forge.reads) == ([HEAD], [])

    @pytest.mark.asyncio
    @pytest.mark.parametrize("outage", ["down", "listing", "raises", "no_repository"])
    async def test_an_unreachable_forge_is_an_answer(self, outage):
        forge = FakeForge(dict(REPORT))
        job = await completed_job(CLAIM, forge)
        if outage == "down":
            forge.is_initialized = False
        elif outage == "listing":
            forge.listing_fails = True
        elif outage == "raises":

            async def broken(repo, ref):
                raise RuntimeError("connection refused")

            forge.list_tree = broken
        else:
            job["repo_name"] = None

        answer = await result(job, forge)

        assert answer["deliverables"][0]["reason"] == "storage_unavailable"
        assert answer["verdict"]["state"] == "look"
        assert answer["revision"] == HEAD

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "sign",
        [{"delivery_failed": True, "delivery_error": "push"}, {"head_commit": None}],
    )
    async def test_an_unproven_delivery_is_never_called_found(self, sign):
        """The branch may be an older state that happens to hold the file."""
        forge = FakeForge(dict(REPORT))
        job = await completed_job({**CLAIM, **sign}, forge)

        for row in (job, approved(job)):
            answer = await result(row, forge)
            assert answer["deliverables"][0]["status"] == "not_checked"
            assert codes(answer["verdict"]) == ["deliverable_unchecked"]


class WorkspaceStore:
    """The workspace store of one job; ``outage`` is what every call raises."""

    def __init__(self, files: dict[str, bytes], outage: Exception | None = None):
        self.files = {f"jobs/{JOB_ID}/{path}": data for path, data in files.items()}
        self.outage = outage

    def list_bounded(self, prefix, max_bytes, max_entries):
        return [
            SimpleNamespace(key=key, size=len(data))
            for key, data in self.files.items()
            if key.startswith(prefix)
        ]

    def get_bounded(self, key, limit):
        return self.files[key]

    async def run(self, operation):
        if self.outage is not None:
            raise self.outage
        return operation(self)


VIRTUAL = {
    "config_override": {"workspace": {"backend": "virtual"}},
    # Every job has a repository. This one never pushes to it.
    "repo_name": "job-never-pushed",
}


class TestReadingTheWorkspaceStore:
    """A job without a machine of its own, such as an officer's worker."""

    @pytest.fixture
    def keep(self, monkeypatch):
        def keep(files, outage=None):
            store = WorkspaceStore(files, outage)
            monkeypatch.setattr(
                job_repo_reads, "with_virtual_workspace_store", store.run
            )
            return store

        return keep

    @pytest.mark.asyncio
    async def test_its_files_are_found_and_opened(self, keep):
        keep({"output/report.md": b"# Report\n", "output/empty.csv": b""})
        named = ["output/report.md", "output/empty.csv", "output/gone.md"]
        claim = {**CLAIM, "head_commit": None, "deliverables": named}
        job, forge = job_row(claim, **VIRTUAL), FakeForge({})
        answer = await result(job, forge)
        assert [(d["path"], d["status"]) for d in answer["deliverables"]] == [
            ("output/report.md", "found"),
            ("output/empty.csv", "empty"),
            ("output/gone.md", "missing"),
        ]
        assert answer["revision"] is None
        opened = await open_result_item(
            job, deliverable_id("output/report.md"), store=STORE, forge=forge
        )
        assert opened.data == b"# Report\n"
        assert forge.listings == forge.reads == []

    @pytest.mark.asyncio
    async def test_a_hidden_file_stays_hidden(self, keep):
        keep({"output/.env": b"KEY=1", "output/report.md": b"x"})
        job = job_row({**CLAIM, "deliverables": ["output/.env"]}, **VIRTUAL)
        answer = await result(job, FakeForge({}))
        assert answer["deliverables"][0]["status"] == "missing"
        with pytest.raises(ItemUnavailable) as refused:
            await open_result_item(
                job, deliverable_id("output/.env"), store=STORE, forge=FakeForge({})
            )
        assert refused.value.status_code == 404

    @pytest.mark.asyncio
    async def test_a_store_out_of_reach_is_an_answer(self, keep):
        keep({}, HTTPException(503, "Workspace storage is unavailable"))
        job = job_row(CLAIM, **VIRTUAL)
        answer = await result(job, FakeForge(REPORT))
        assert answer["deliverables"][0]["status"] == "not_checked"
        assert answer["deliverables"][0]["reason"] == "storage_unavailable"
        with pytest.raises(ItemUnavailable) as refused:
            await open_result_item(
                job,
                deliverable_id("output/report.md"),
                store=STORE,
                forge=FakeForge({}),
            )
        assert refused.value.status_code == 503

    @pytest.mark.asyncio
    async def test_a_job_that_got_a_machine_is_read_from_its_repository(self, keep):
        keep({}, AssertionError("read the store"))
        context = {"workspace_container": {"status": "released"}}
        job = job_row(CLAIM, **VIRTUAL, context=context)
        answer = await result(job, FakeForge(REPORT))
        assert answer["deliverables"][0]["status"] == "found"


class TestMoreThanFits:
    """A cap may shorten the list; it may not hide what is wrong."""

    @pytest.mark.asyncio
    async def test_a_required_file_that_is_missing_is_shown(self):
        files = {f"output/f{i}.md": b"x" for i in range(200)}
        forge = FakeForge(files)
        job = await completed_job(
            {**CLAIM, "deliverables": list(files)},
            forge,
            context={"required_deliverables": ["output/final.pdf"]},
        )

        answer = await result(job, forge)

        assert answer["verdict"] == {
            "state": "problem",
            "reasons": [{"code": "deliverable_missing", "count": 1}],
        }
        shown = [item["path"] for item in answer["deliverables"]]
        assert shown == [*list(files)[:199], "output/final.pdf"]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("wrong", ["missing", "empty"])
    async def test_every_named_file_counts_in_the_verdict(self, wrong):
        named = [f"output/f{i}.md" for i in range(450)]
        bad = named[220:]
        files = {path: b"x" for path in named if path not in bad}
        if wrong == "empty":
            files.update(dict.fromkeys(bad, b""))
        forge = FakeForge(files)
        job = await completed_job({**CLAIM, "deliverables": named}, forge)

        answer = await result(job, forge)

        assert answer["verdict"]["reasons"] == [
            {"code": f"deliverable_{wrong}", "count": 230}
        ]
        assert [item["path"] for item in answer["deliverables"]] == bad[:200]

    @pytest.mark.asyncio
    async def test_a_failed_check_is_shown(self):
        checks = [{"title": f"c{i}", "status": "passed"} for i in range(50)]
        checks[45] = {"title": "payment", "status": "failed"}
        forge = FakeForge(dict(REPORT))
        job = await completed_job({**CLAIM, "checks": checks}, forge)

        for row in (job, approved(job)):
            answer = await result(row, forge)
            assert codes(answer["verdict"]) == ["check_failed"]
            assert [check["title"] for check in answer["checks"]] == [
                *(f"c{i}" for i in range(39)),
                "payment",
            ]


class TestWording:
    @pytest.mark.asyncio
    async def test_everything_the_worker_wrote_is_sanitized(self):
        forge = FakeForge({"evidence/a.txt": b"x"})
        payload = {
            **CLAIM,
            "summary": f"pushed with {SECRET}",
            "notes": f"token: {SECRET}",
            "outcome": SECRET,
            "deliverables": [f"output/{SECRET}.md"],
            "evidence": [{"label": f"run {SECRET}", "source": "evidence/a.txt"}],
            "checks": [{"title": SECRET, "status": "passed", "detail": SECRET}],
        }
        finding = {"id": "F1", "severity": "low", "claim": f"leaks {SECRET}"}
        rounds = [critic_round(1, "approved", opened=[finding])]
        job = await completed_job(
            payload, forge, context={"verification_rounds": rounds}
        )
        for row in (job, approved(job)):
            answer = await result(row, forge)
            assert SECRET not in str(answer)
            assert str(answer).count("[REDACTED]") >= 8

    @pytest.mark.asyncio
    async def test_a_cut_never_leaves_half_a_secret(self):
        """Cut first, a key has no end marker any more and is not seen as one."""
        key = f"-----BEGIN PRIVATE KEY-----\n{'QUJD' * 400}\n-----END PRIVATE KEY-----"
        forge = FakeForge({**REPORT, "evidence/a.txt": b"x"})
        payload = {
            **CLAIM,
            "evidence": [{"label": "x" * 170 + key, "source": "evidence/a.txt"}],
            "checks": [
                {"title": "x" * 170 + f" {SECRET}", "status": "passed", "detail": key}
            ],
        }
        job = await completed_job(payload, forge)

        for row in (job, approved(job)):
            answer = await result(row, forge)
            (check,) = answer["checks"]
            assert check["detail"] == "[REDACTED]"
            assert "ghp_" not in check["title"]
            assert "QUJD" not in str(answer)
            assert "QUJD" not in str(row["context"]["evidence_manifest"])

    @pytest.mark.asyncio
    async def test_malformed_payload_fields_do_not_break_the_page(self):
        forge = FakeForge(dict(REPORT))
        job = await completed_job(
            {
                **CLAIM,
                "deliverables": [None, {"path": "x"}, "output/report.md"],
                "confidence": "very",
                "citations": "many",
                "evidence": "a.png",
                "checks": {"title": "x"},
                "timestamp": 12,
            },
            forge,
            context={"verification_rounds": ["x", None], "pull_request": "x"},
        )
        answer = await result(job, forge)
        assert answer["citations"] is None and answer["review"] is None
        assert [item["path"] for item in answer["deliverables"]] == ["output/report.md"]


async def served(job, forge, item_id):
    return await get(application(job, forge), f"{RESULT}/items/{item_id}/content")


class TestContent:
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("name", "data", "media_type", "inline"),
        [
            ("shot.png", png(8, 8), "image/png", True),
            ("a.pdf", b"%PDF-1.7\n", "application/pdf", True),
            ("a.webm", b"\x1a\x45\xdf\xa3....webm", "video/webm", True),
            (
                "page.html",
                b"<script>alert(1)</script>",
                "text/plain; charset=utf-8",
                True,
            ),
            ("a.md", b"# Hi", "text/plain; charset=utf-8", True),
            ("logo.svg", b"<svg onload='x()'/>", "image/svg+xml", False),
            (
                "page.html",
                b"<?xml version='1.0'?><!-- a --><!---->\n<svg onload='x()'/>",
                "image/svg+xml",
                False,
            ),
            ("a.docx", b"PK\x03\x04....", None, False),
            ("a.bin", b"\0\1\2", "application/octet-stream", False),
            # A lie in the name changes nothing about how it is sent.
            (
                "fake.png",
                b"<script>alert(1)</script>",
                "text/plain; charset=utf-8",
                True,
            ),
            ("fake.html", b"\0\1\2", "application/octet-stream", False),
        ],
    )
    async def test_the_server_decides_the_type(self, name, data, media_type, inline):
        for folder in ("output", "evidence"):
            forge = FakeForge({f"{folder}/{name}": data})
            job = await completed_job(
                {
                    **CLAIM,
                    "deliverables": [f"output/{name}"] if folder == "output" else [],
                },
                forge,
            )
            answer = await result(job, forge)
            (item,) = answer["deliverables"] or answer["evidence"]

            response = await served(job, forge, item["id"])

            assert response.status_code == 200, response.text
            assert response.content == data
            if media_type:
                assert response.headers["content-type"] == media_type
            disposition = response.headers["content-disposition"]
            assert disposition.startswith("inline" if inline else "attachment")
            assert disposition.endswith(f"filename*=UTF-8''{name}")
            assert response.headers["x-content-type-options"] == "nosniff"
            assert (
                response.headers["content-security-policy"]
                == "sandbox; default-src 'none'"
            )
            assert "x-redacted-count" not in response.headers

    @pytest.mark.asyncio
    async def test_a_file_name_cannot_write_a_header(self):
        name = 'a"\r\nSet-Cookie: x=1; ü.txt'
        forge = FakeForge({f"evidence/{name}": b"x"})
        job = await completed_job({**CLAIM, "deliverables": []}, forge)
        (item,) = (await result(job, forge))["evidence"]

        response = await served(job, forge, item["id"])

        assert response.status_code == 200
        assert "set-cookie" not in response.headers
        assert "%0D%0ASet-Cookie" in response.headers["content-disposition"]

    @pytest.mark.asyncio
    async def test_evidence_text_is_redacted_and_a_deliverable_is_not(self):
        source = f"token: {SECRET}\n".encode()
        forge = FakeForge({"output/app.env": source, "evidence/run.log": source})
        job = await completed_job({**CLAIM, "deliverables": ["output/app.env"]}, forge)
        answer = await result(job, forge)

        product = await served(job, forge, answer["deliverables"][0]["id"])
        proof = await served(job, forge, answer["evidence"][0]["id"])

        assert product.content == source
        assert SECRET not in proof.text and "[REDACTED]" in proof.text
        assert proof.headers["x-redacted-count"] == "1"

    @pytest.mark.asyncio
    async def test_an_id_opens_only_what_the_job_named(self):
        forge = FakeForge(
            {**REPORT, "todos.yaml": b"private", "repos/shop/a.py": b"private"}
        )
        job = await completed_job(
            {
                **CLAIM,
                "deliverables": [
                    "output/report.md",
                    "output",
                    "repos/shop/a.py",
                    "kb:note",
                    "pr:acme/shop",
                    "../todos.yaml",
                ],
            },
            forge,
        )
        refused = [
            deliverable_id("todos.yaml"),
            deliverable_id("output"),
            deliverable_id("repos/shop/a.py"),
            deliverable_id("kb:note"),
            deliverable_id("pr:acme/shop"),
            deliverable_id("../todos.yaml"),
            "todos.yaml",
            "output%2Freport.md",
            "ev_000000000000",
            job["context"]["evidence_manifest"]["entries"][0]["id"],
        ]
        forge.reads.clear()
        for item_id in refused:
            assert (await served(job, forge, item_id)).status_code == 404, item_id
        assert forge.reads == []
        found = await served(job, forge, deliverable_id("output/report.md"))
        assert found.status_code == 200

    @pytest.mark.asyncio
    async def test_what_cannot_be_sent_says_why(self, monkeypatch):
        forge = FakeForge({**REPORT, "evidence/a.txt": b"x"})
        job = await completed_job(CLAIM, forge)
        report = deliverable_id("output/report.md")
        proof = (await result(job, forge))["evidence"][0]["id"]

        async def status(item_id):
            with pytest.raises(ItemUnavailable) as caught:
                await open_result_item(job, item_id, store=STORE, forge=forge)
            assert "job-7c1f3a52" not in caught.value.detail
            return caught.value.status_code

        forge.files["evidence/a.txt"] = b"y"
        assert await status(proof) == 409
        forge.is_initialized = False
        assert [await status(report), await status(proof)] == [503, 503]
        forge.is_initialized = True
        monkeypatch.setattr(job_result, "CONTENT_LIMIT_BYTES", 3)
        assert await status(report) == 413
        del forge.files["output/report.md"]
        assert await status(report) == 404

    @pytest.mark.asyncio
    async def test_a_link_is_not_a_deliverable(self):
        forge = FakeForge({"output/report.md": b"/nowhere", "output/kit/a": b"/etc"})
        forge.links = set(forge.files)
        named = ["output/report.md", "output/kit"]
        job = await completed_job({**CLAIM, "deliverables": named}, forge)

        answer = await result(job, forge)

        assert answer["verdict"]["reasons"] == [
            {"code": "deliverable_missing", "count": 2}
        ]
        for path in named:
            assert (await served(job, forge, deliverable_id(path))).status_code == 404
        assert forge.reads == []

    @pytest.mark.asyncio
    async def test_a_file_too_large_to_serve_says_so_and_stays_found(self, monkeypatch):
        monkeypatch.setattr(job_result, "CONTENT_LIMIT_BYTES", 8)
        forge = FakeForge(
            {"output/report.md": b"123456789", "output/b.md": b"12345678"}
        )
        job = await completed_job(
            {**CLAIM, "deliverables": ["output/report.md", "output/b.md"]}, forge
        )

        answer = await result(job, forge)

        assert answer["verdict"] == {"state": "ready", "reasons": []}
        assert [
            (item["status"], item["reason"]) for item in answer["deliverables"]
        ] == [
            ("found", "too_large"),
            ("found", None),
        ]
        codes_sent = [
            (await served(job, forge, item["id"])).status_code
            for item in answer["deliverables"]
        ]
        assert codes_sent == [413, 200]

    @pytest.mark.asyncio
    async def test_a_long_text_is_a_download_in_the_list_and_in_the_answer(
        self, monkeypatch
    ):
        monkeypatch.setattr(job_result, "TEXT_PREVIEW_LIMIT_BYTES", 10)
        forge = FakeForge({"output/a.log": b"x" * 11, "evidence/b.log": b"x" * 11})
        job = await completed_job({**CLAIM, "deliverables": ["output/a.log"]}, forge)
        answer = await result(job, forge)
        for item in itertools.chain(answer["deliverables"], answer["evidence"]):
            assert item["preview"] is None
            response = await served(job, forge, item["id"])
            assert response.headers["content-disposition"].startswith("attachment")
