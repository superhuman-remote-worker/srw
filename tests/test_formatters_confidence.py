"""Confidence rendering in knowledge-note and frozen-job formatters.

Regression coverage for the MCP `list_knowledge_notes` crash: confidence is a
Postgres enum string (`'high'`/`'medium'`/`'low'`), but the formatters applied a
`%` float format spec, raising `Unknown format code '%' for object of type 'str'`.
See knowledge-base/knowledge/issues/mcp_knowledge_notes_confidence_percent_format_crash.md.
"""

import pytest

from shared.orch_surface.formatters import (
    _fmt_confidence,
    format_frozen_job,
    format_job_detail,
    format_job_summary,
    format_jobs,
    format_knowledge_note_detail,
    format_knowledge_notes,
    format_knowledge_search,
    format_knowledge_summary,
)


class TestFmtConfidence:
    def test_enum_string_passthrough(self):
        assert _fmt_confidence("high") == "high"
        assert _fmt_confidence("medium") == "medium"
        assert _fmt_confidence("low") == "low"

    def test_float_in_unit_range_is_percent(self):
        assert _fmt_confidence(0.82) == "82%"
        assert _fmt_confidence(0.0) == "0%"
        assert _fmt_confidence(1.0) == "100%"

    def test_int_zero_one_is_percent(self):
        assert _fmt_confidence(0) == "0%"
        assert _fmt_confidence(1) == "100%"

    def test_out_of_range_numeric_is_plain(self):
        assert _fmt_confidence(82) == "82"
        assert _fmt_confidence(-1) == "-1"
        assert _fmt_confidence(3.5) == "3.5"

    def test_bool_is_not_percent(self):
        # bool is an int subclass; guard so True doesn't render as "100%".
        assert _fmt_confidence(True) == "True"
        assert _fmt_confidence(False) == "False"


class TestFormatKnowledgeNotes:
    def _note(self, confidence):
        return {
            "notes": [
                {
                    "id": "n1",
                    "title": "A note",
                    "type": "insight",
                    "status": "active",
                    "properties": {"confidence": confidence},
                    "preview": "preview",
                }
            ],
            "total": 1,
            "offset": 0,
            "limit": 50,
        }

    @pytest.mark.parametrize(
        "confidence,expected",
        [
            ("high", "confidence: high"),
            (0.82, "confidence: 82%"),
            (82, "confidence: 82"),
        ],
    )
    def test_renders_confidence_without_crashing(self, confidence, expected):
        out = format_knowledge_notes(self._note(confidence))
        assert expected in out

    def test_string_confidence_does_not_raise(self):
        # The original bug: f"{'high':.0%}" -> ValueError.
        out = format_knowledge_notes(self._note("high"))
        assert "A note" in out

    def test_none_confidence_omits_line(self):
        out = format_knowledge_notes(self._note(None))
        assert "confidence:" not in out


class TestDerivedNoteType:
    """A type the note's file does not name is marked in every MCP answer."""

    @pytest.mark.parametrize(
        "flag,shown",
        [({"type_derived": True}, "issue, derived"), ({}, "issue")],
    )
    def test_every_answer_marks_it(self, flag, shown):
        note = {
            "id": "n1",
            "title": "A note",
            "type": "issue",
            "status": "active",
            **flag,
        }
        page = {
            "notes": [note],
            "total": 1,
            "query": "q",
            "hits": [{"note": note, "score": 0.1}],
        }
        assert f"[{shown}] A note" in format_knowledge_notes(page)
        assert f"[{shown}] A note" in format_knowledge_search(page)
        assert f"[{shown}] A note" in format_knowledge_summary(
            "p",
            {
                "notes": 1,
                "recent": [note],
                "index": {
                    "state": "ok",
                    "embedding": "off",
                    "embedded": 0,
                    "pending": 1,
                    "failed": 0,
                    "skipped": [],
                },
            },
        )
        assert f"Type: {shown}\n" in format_knowledge_note_detail(note)


def test_a_search_by_words_only_says_so():
    page = {"hits": [], "query": "q"}
    assert "words only" in format_knowledge_search({**page, "mode": "words"})
    assert "words only" not in format_knowledge_search({**page, "mode": "hybrid"})


class TestFormatKnowledgeNoteDetail:
    def _detail(self, confidence):
        return {
            "id": "n1",
            "title": "A note",
            "type": "insight",
            "status": "active",
            "properties": {"confidence": confidence},
            "body": "body",
        }

    @pytest.mark.parametrize(
        "confidence,expected",
        [
            ("high", "Confidence: high"),
            (0.82, "Confidence: 82%"),
            (82, "Confidence: 82"),
        ],
    )
    def test_renders_confidence_without_crashing(self, confidence, expected):
        out = format_knowledge_note_detail(self._detail(confidence))
        assert expected in out

    def test_none_confidence_omits_line(self):
        out = format_knowledge_note_detail(self._detail(None))
        assert "Confidence:" not in out

    def test_knowledge_detail_keeps_zero_phase_and_the_embedding_retry_time(self):
        note = self._detail("high")
        note["properties"]["phase"] = 0
        note["index"] = {
            "text": "ready",
            "embedding": "failed",
            "error": "Model busy",
            "next_attempt_at": "2027-01-02T03:04:05+00:00",
        }
        out = format_knowledge_note_detail(note)
        assert "Model busy" in out and "2027-01-02T03:04:05+00:00" in out
        assert "Phase: 0" in out


class TestFormatKnowledgeNoteDetailLinks:
    def _detail(self, **links):
        return {**TestFormatKnowledgeNoteDetail()._detail("high"), "links": links}

    def test_links_are_printed_with_their_direction(self):
        both = {"id": "bowl", "title": "Bowl"}
        out = format_knowledge_note_detail(
            self._detail(
                outgoing=[{"id": "soup", "title": "Soup"}, both],
                incoming=[{"id": "pot", "title": None}, both],
                unresolved=["spoon"],
            )
        )
        assert "--- Linked notes (3) ---" in out
        assert "  → Soup (soup)" in out
        assert "  ← pot (pot)" in out
        assert "  ↔ Bowl (bowl)" in out
        assert "Unresolved links: spoon" in out

    def test_only_twenty_are_printed_and_the_rest_counted(self):
        targets = [{"id": f"t{i:02d}", "title": f"T{i:02d}"} for i in range(120)]
        out = format_knowledge_note_detail(self._detail(outgoing=targets))
        assert sum(1 for line in out.splitlines() if line.startswith("  → ")) == 20
        assert "--- Linked notes (120) ---" in out
        assert "  ... and 100 more" in out

    def test_no_links_no_section(self):
        assert "Linked notes" not in format_knowledge_note_detail(self._detail())


class TestFormatFrozenJob:
    @pytest.mark.parametrize(
        "confidence,expected",
        [
            ("high", "Confidence: high"),
            (0.82, "Confidence: 82%"),
            (82, "Confidence: 82"),
        ],
    )
    def test_renders_confidence_without_crashing(self, confidence, expected):
        out = format_frozen_job("job1", {"summary": "s", "confidence": confidence})
        assert expected in out

    def test_none_confidence_omits_line(self):
        out = format_frozen_job("job1", {"summary": "s"})
        assert "Confidence:" not in out


class TestJobErrorFormatters:
    def test_job_detail_uses_error_message(self):
        out = format_job_detail(
            {
                "id": "job1",
                "status": "failed",
                "config_name": "critic",
                "error_message": "workspace unavailable",
            }
        )
        assert "Error: workspace unavailable" in out

    def test_job_summary_uses_error_message(self):
        # E1: format_job_summary now takes (job_id, envelope) — the truthful
        # read envelope from officer_supervision_surface §4.
        out = format_job_summary(
            "job1",
            {
                "observed_at": "2026-08-14T12:00:00+00:00",
                "sources": [{"name": "control_db", "status": "fresh"}],
                "data": {
                    "job": {
                        "id": "job1",
                        "status": "failed",
                        "config_name": "critic",
                        "error_message": "grant denied",
                    }
                },
            },
        )
        assert "Error: grant denied" in out
        assert "Config: critic" in out

    def test_job_list_uses_error_message(self):
        out = format_jobs(
            [
                {
                    "id": "job1",
                    "status": "failed",
                    "config_name": "critic",
                    "error_message": "clone failed",
                }
            ]
        )
        assert "Error: clone failed" in out

    def test_blocked_delivery_is_not_rendered_as_cancellation_or_success(self):
        job = {
            "id": "job1",
            "status": "cancelled",
            "completion_outcome_kind": "blocked_undelivered",
            "config_name": "executor",
            "error_message": "declared pull request was not delivered",
        }
        detail = format_job_detail(job)
        listed = format_jobs([job])
        summary = format_job_summary(
            "job1",
            {
                "observed_at": "2026-08-24T12:00:00+00:00",
                "sources": [{"name": "control_db", "status": "fresh"}],
                "data": {"job": job},
            },
        )
        for rendered in (detail, listed, summary):
            assert "blocked_undelivered" in rendered
            assert "Status: cancelled" not in rendered

    @pytest.mark.parametrize(
        ("phases", "expected"),
        [
            (True, ["Plans in phases: yes"]),
            (False, ["Plans in phases: no"]),
            # A job from before the setting, or on a custom harness, states
            # none: no line rather than a guess.
            (None, []),
            ("missing", []),
        ],
    )
    def test_job_detail_says_whether_the_job_plans_in_phases(self, phases, expected):
        job = {"id": "job1", "status": "processing", "config_name": "general-worker"}
        if phases != "missing":
            job["phases"] = phases
        lines = format_job_detail(job).splitlines()
        assert [line for line in lines if line.startswith("Plans in phases:")] == (
            expected
        )
        assert not any(line.startswith("Mode:") for line in lines)

    def test_operator_pause_hold_is_visible_in_job_detail(self):
        held = {
            "id": "job1",
            "status": "paused",
            "context": {
                "_operator_pause_hold": {
                    "version": 1,
                    "hold_id": "h1",
                    "paused_by": "user-a",
                    "paused_at": "2026-09-23T10:00:00+00:00",
                }
            },
        }
        detail = format_job_detail(held)
        assert "Operator pause hold" in detail
        assert "paused_by=user-a" in detail
        assert "Operator pause hold" not in format_job_detail(
            {"id": "job1", "status": "paused", "context": {}}
        )

    def test_workspace_contract_is_prominent_without_transport_details(self):
        job = {
            "id": "job1",
            "status": "created",
            "workspace_contract": {
                "requested_backend": "vm",
                "assigned_backend": "vm",
                "effective_backend": None,
                "state": "mismatch",
                "failure": "sandbox_ready_for_vm_assignment",
                "stale_backend": "sandbox",
            },
        }
        detail = format_job_detail(job)
        listed = format_jobs([job])
        for rendered in (detail, listed):
            assert "requested=vm" in rendered
            assert "assigned=vm" in rendered
            assert "effective=unavailable" in rendered
            assert "stale sandbox" in rendered
            assert "host" not in rendered


def test_workspace_recovery_hold_has_accurate_origin():
    detail = format_job_detail(
        {
            "id": "recovery-held",
            "status": "paused",
            "context": {
                "_operator_pause_hold": {
                    "source": "workspace_recovery_exhausted",
                    "paused_by": None,
                }
            },
        }
    )
    assert "Workspace recovery hold" in detail
    # Written before the kept-and-gone facts: only what is always true.
    assert (
        "Workspace recovery hold: retries exhausted; held until an explicit Resume "
        "or Cancel. The job's saved progress is kept."
    ) in detail
    assert "checkpoints" not in detail
    assert "Operator pause hold" not in detail


def test_interrupted_workspace_hold_reports_uncertainty_and_resume_gate():
    detail = format_job_detail(
        {
            "id": "uncertain-workspace",
            "status": "paused",
            "context": {
                "_operator_pause_hold": {
                    "source": "workspace_recovery_unavailable",
                    "paused_by": None,
                },
                "workspace_container": {"recovery_cleanup": {"phase": "pending"}},
            },
        }
    )
    assert "Workspace recovery hold" in detail
    assert "interrupted command outcome is unknown" in detail
    assert "cleanup must settle before Resume" in detail
    assert "Operator pause hold" not in detail
