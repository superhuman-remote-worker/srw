"""A job ends with one of the outcomes its expert declares.

An expert may declare a closed set (``completion.outcomes``). Only then does
``job_complete`` take a required ``outcome`` argument with exactly those
values; every other job's tool, journal call and freeze are what they were.
The value is journaled with the decision, copied into the freeze data, and
read by the orchestrator from ``jobs.freeze_data`` (never from the decision
journal, which the final status write may remove).

Design: knowledge-base/knowledge/features/officer_wake_gate_and_worker.md §2.3.
"""

from __future__ import annotations

import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from agent.tools.core.job import (
    JOB_COMPLETE_DESCRIPTION_WITHOUT_TODO_TOOL,
    OUTCOMES_METADATA_KEY,
    _final_phase_data,
    create_job_tools,
    job_complete_description,
)
from agent.tools.description_manager import apply_job_complete_description
from orchestrator.services import verification_workflow
from orchestrator.services.completion import get_declared_outcomes, job_outcome
from shared.declared_outcomes import (
    MAX_OUTCOMES,
    accepted_outcome,
    declared_outcomes,
)
from tests._tool_invoke import invoke_tool

JOB_ID = "job-with-outcomes"
WAKE = {"completion": {"outcomes": ["wake", "no_wake"]}}


@pytest.fixture(autouse=True)
def _clean_caches():
    _final_phase_data.clear()
    yield
    _final_phase_data.clear()


def _context(config, client=None) -> MagicMock:
    context = MagicMock()
    context.job_id = JOB_ID
    context.config = config
    context.has_workspace.return_value = True
    context.workspace_manager = MagicMock()
    context.has_todo.return_value = False
    context.orchestrator_client = client
    context.subagent_runtime = None
    context._resolved_tool_names = ["job_complete", "read_file"]
    return context


def _job_complete(config, client=None):
    _, job_complete = create_job_tools(_context(config, client))
    return job_complete


def _schema(tool) -> dict:
    return tool.tool_call_schema.model_json_schema()


class TestTheDeclaration:
    def test_the_declared_names_in_their_order(self):
        assert declared_outcomes(WAKE) == ("wake", "no_wake")

    @pytest.mark.parametrize(
        "config",
        [
            None,
            {},
            {"completion": None},
            {"completion": {}},
            {"completion": {"outcomes": []}},
            {"completion": {"outcomes": "wake"}},
            {"completion": ["wake"]},
            MagicMock(),
        ],
    )
    def test_anything_else_declares_nothing(self, config):
        assert declared_outcomes(config) == ()

    def test_invalid_and_repeated_names_are_dropped(self):
        config = {
            "completion": {
                "outcomes": ["wake", "Wake", "no wake", "", 7, "wake", "x" * 33, "ok_2"]
            }
        }
        assert declared_outcomes(config) == ("wake", "ok_2")

    def test_the_list_is_cut_at_the_cap(self):
        names = [f"o{i}" for i in range(MAX_OUTCOMES + 3)]
        assert declared_outcomes({"completion": {"outcomes": names}}) == tuple(
            names[:MAX_OUTCOMES]
        )

    def test_only_a_declared_value_is_accepted(self):
        assert accepted_outcome(WAKE, "wake") == "wake"
        assert accepted_outcome(WAKE, "maybe") is None
        assert accepted_outcome(WAKE, None) is None
        assert accepted_outcome({}, "wake") is None


class TestTheTool:
    def test_without_a_declaration_the_tool_has_no_outcome(self):
        tool = _job_complete({})
        assert "outcome" not in _schema(tool)["properties"]
        assert "outcome" not in tool.description
        assert not (tool.metadata or {}).get(OUTCOMES_METADATA_KEY)

    def test_a_mock_config_declares_nothing(self):
        # Many tests hand the factory a MagicMock context; its config must
        # never read as a declaration.
        tool = _job_complete(MagicMock())
        assert "outcome" not in _schema(tool)["properties"]

    def test_a_declaration_adds_one_required_argument_with_exactly_those_values(
        self,
    ):
        tool = _job_complete(WAKE)
        schema = _schema(tool)
        assert tool.name == "job_complete"
        assert schema["properties"]["outcome"]["enum"] == ["wake", "no_wake"]
        assert "outcome" in schema["required"]
        assert tool.metadata[OUTCOMES_METADATA_KEY] == ["wake", "no_wake"]

    def test_every_other_argument_is_the_plain_tools(self):
        plain = _schema(_job_complete({}))["properties"]
        declared = dict(_schema(_job_complete(WAKE))["properties"])
        declared.pop("outcome")
        assert declared == plain

    def test_the_description_names_the_outcomes_as_one_more_argument(self):
        plain = _job_complete({}).description
        declared = _job_complete(WAKE).description
        line = "    outcome: The result of this job. Required. One of: wake, no_wake."
        assert line in declared
        assert declared.replace("\n" + line, "") == plain
        assert declared.index(line) < declared.index("Returns:")

    def test_a_job_without_todo_complete_keeps_the_line_in_its_own_text(self):
        names = ["job_complete", "read_file"]
        assert (
            job_complete_description(names)
            == JOB_COMPLETE_DESCRIPTION_WITHOUT_TODO_TOOL
        )
        declared = job_complete_description(names, ("wake", "no_wake"))
        assert "One of: wake, no_wake." in declared
        assert "strategic phase" not in declared
        # A job that binds todo_complete keeps the description it was built with.
        assert job_complete_description(names + ["todo_complete"], ("wake",)) is None

    def test_the_bind_time_copy_keeps_the_line_and_the_schema(self):
        tools = [_job_complete(WAKE)]
        (bound,) = apply_job_complete_description(tools, ["job_complete", "read_file"])
        assert "One of: wake, no_wake." in bound.description
        assert "strategic phase" not in bound.description
        assert _schema(bound)["properties"]["outcome"]["enum"] == ["wake", "no_wake"]

    def test_the_bind_time_copy_of_the_plain_tool_is_unchanged(self):
        tools = [_job_complete({})]
        (bound,) = apply_job_complete_description(tools, ["job_complete", "read_file"])
        assert bound.description == JOB_COMPLETE_DESCRIPTION_WITHOUT_TODO_TOOL


class TestTheCall:
    @pytest.mark.asyncio
    async def test_the_outcome_is_journaled_and_kept_with_the_decision(self):
        client = MagicMock()
        client.record_completion_decision = AsyncMock(return_value={"recorded": True})
        tool = _job_complete(WAKE, client)

        result = await invoke_tool(
            tool,
            {"summary": "Nothing new.", "deliverables": [], "outcome": "no_wake"},
        )

        assert "Outcome: no_wake" in result
        assert client.record_completion_decision.await_args.kwargs["outcome"] == (
            "no_wake"
        )
        assert _final_phase_data[JOB_ID]["outcome"] == "no_wake"

    @pytest.mark.asyncio
    async def test_a_value_outside_the_set_never_reaches_the_tool_body(self):
        client = MagicMock()
        client.record_completion_decision = AsyncMock(return_value={"recorded": True})
        tool = _job_complete(WAKE, client)

        with pytest.raises(Exception):
            await invoke_tool(
                tool, {"summary": "x", "deliverables": [], "outcome": "maybe"}
            )
        client.record_completion_decision.assert_not_awaited()
        assert JOB_ID not in _final_phase_data

    @pytest.mark.asyncio
    async def test_a_missing_outcome_is_refused_by_the_schema(self):
        tool = _job_complete(WAKE, None)
        with pytest.raises(Exception):
            await invoke_tool(tool, {"summary": "x", "deliverables": []})
        assert JOB_ID not in _final_phase_data

    @pytest.mark.asyncio
    async def test_a_plain_job_sends_and_keeps_no_outcome(self):
        client = MagicMock()
        client.record_completion_decision = AsyncMock(return_value={"recorded": True})
        tool = _job_complete({}, client)

        result = await invoke_tool(tool, {"summary": "Done.", "deliverables": []})

        assert "Outcome" not in result
        assert "outcome" not in client.record_completion_decision.await_args.kwargs
        assert "outcome" not in _final_phase_data[JOB_ID]


class TestTheClient:
    @pytest.mark.asyncio
    async def test_the_body_carries_the_outcome_only_when_given(self):
        from agent.api.orchestrator_client import OrchestratorClient

        client = OrchestratorClient.__new__(OrchestratorClient)
        client.orchestrator_url = "http://orchestrator"
        client._client = MagicMock()
        response = MagicMock(status_code=200)
        response.json.return_value = {"recorded": True}
        client._client.post = AsyncMock(return_value=response)

        await client.record_completion_decision(
            job_id="j1",
            tool_call_id="c1",
            summary="s",
            deliverables=[],
            confidence=1.0,
        )
        assert "outcome" not in client._client.post.await_args.kwargs["json"]

        await client.record_completion_decision(
            job_id="j1",
            tool_call_id="c2",
            summary="s",
            deliverables=[],
            confidence=1.0,
            outcome="wake",
        )
        assert client._client.post.await_args.kwargs["json"]["outcome"] == "wake"


def _finalize(autonomy: str, decision: dict):
    from agent.core.phase import finalize_job

    workspace = MagicMock()
    workspace.git_manager = None
    workspace.get_head_commit.return_value = None
    workspace.get_content_tree.return_value = None
    state = {
        "job_id": JOB_ID,
        "metadata": {},
        "phase_number": 0,
        "is_final_phase": True,
        "completion_decision": decision,
    }
    config = SimpleNamespace(autonomy=autonomy) if autonomy else None
    return finalize_job(state, workspace, MagicMock(), config=config)


DECISION = {
    "summary": "Something arrived.",
    "deliverables": [],
    "confidence": 1.0,
    "tool_call_id": "call-1",
}


class TestTheFreeze:
    def test_review_autonomy_freezes_with_the_outcome(self):
        result = _finalize("review", {**DECISION, "outcome": "wake"})
        assert result.freeze_data["freeze_type"] == "job_complete"
        assert result.freeze_data["outcome"] == "wake"

    def test_full_autonomy_completes_with_the_outcome(self):
        result = _finalize("full", {**DECISION, "outcome": "no_wake"})
        assert result.freeze_data["status"] == "job_completed"
        assert result.freeze_data["outcome"] == "no_wake"

    @pytest.mark.parametrize("autonomy", ["review", "full"])
    def test_a_decision_without_an_outcome_freezes_without_one(self, autonomy):
        result = _finalize(autonomy, dict(DECISION))
        assert "outcome" not in result.freeze_data


def _job(outcomes, **fields) -> dict:
    """A job row whose frozen config declares ``outcomes``."""
    agent = {"completion": {"outcomes": outcomes}} if outcomes is not None else {}
    return {
        "id": "j1",
        "status": "processing",
        "context": {},
        "resolved_config": {"agent": agent},
        **fields,
    }


class TestTheJournal:
    """The orchestrator stores an outcome only when the job's frozen config
    declares it (mocked store, as ``tests/test_completion_decision_journal.py``)."""

    async def _record(self, job, **overrides):
        db = MagicMock()
        db.get_job = AsyncMock(return_value=job)
        db.set_completion_decision = AsyncMock(return_value=True)
        kwargs = dict(
            job_id="j1",
            tool_call_id="call-1",
            summary="Done.",
            deliverables=[],
            confidence=0.9,
            notes=None,
        )
        kwargs.update(overrides)
        dependencies = SimpleNamespace(store=db)
        answer = await verification_workflow.record_completion_decision(
            **kwargs, dependencies=dependencies
        )
        return answer, db

    @pytest.mark.asyncio
    async def test_a_declared_outcome_is_stored(self):
        answer, db = await self._record(_job(["wake", "no_wake"]), outcome="no_wake")
        assert answer["decision"]["outcome"] == "no_wake"
        assert db.set_completion_decision.await_args.args[1]["outcome"] == "no_wake"

    @pytest.mark.asyncio
    @pytest.mark.parametrize("value", ["maybe", "", None, 3, ["wake"]])
    async def test_an_undeclared_value_is_dropped_not_refused(self, value):
        answer, _ = await self._record(_job(["wake", "no_wake"]), outcome=value)
        assert answer["recorded"] is True
        assert "outcome" not in answer["decision"]

    @pytest.mark.asyncio
    async def test_a_job_without_a_declaration_stores_none(self):
        answer, _ = await self._record(_job(None), outcome="wake")
        assert "outcome" not in answer["decision"]

    @pytest.mark.asyncio
    async def test_an_older_agent_that_sends_no_outcome_is_accepted(self):
        answer, _ = await self._record(_job(["wake", "no_wake"]))
        assert answer["recorded"] is True
        assert "outcome" not in answer["decision"]


class TestTheReader:
    def test_the_declaration_is_read_from_the_frozen_config(self):
        assert get_declared_outcomes(_job(["wake", "no_wake"])) == ("wake", "no_wake")
        assert get_declared_outcomes(_job(None)) == ()
        # Nested in ``extra`` when the serializer did not flatten it.
        nested = {"resolved_config": {"agent": {"extra": WAKE}}}
        assert get_declared_outcomes(nested) == ("wake", "no_wake")
        # A JSON string, as some reads return the column.
        text = {"resolved_config": json.dumps({"agent": WAKE})}
        assert get_declared_outcomes(text) == ("wake", "no_wake")

    def test_the_outcome_is_read_from_the_freeze_data(self):
        job = _job(["wake", "no_wake"], freeze_data={"outcome": "no_wake"})
        assert job_outcome(job) == "no_wake"
        job["freeze_data"] = json.dumps({"outcome": "wake"})
        assert job_outcome(job) == "wake"

    @pytest.mark.parametrize(
        "freeze", [None, {}, {"outcome": "maybe"}, {"outcome": None}, "not json", []]
    )
    def test_anything_else_is_no_outcome(self, freeze):
        assert job_outcome(_job(["wake", "no_wake"], freeze_data=freeze)) is None

    def test_the_decision_journal_is_not_the_source(self):
        # With completion commands on, the final status write removes
        # context.completion_decision; a reader that used it would lose the
        # outcome of every finished job.
        job = _job(
            ["wake", "no_wake"],
            context={"completion_decision": {"outcome": "wake"}},
            freeze_data=None,
        )
        assert job_outcome(job) is None

    def test_an_outcome_of_a_job_without_a_declaration_is_none(self):
        assert job_outcome(_job(None, freeze_data={"outcome": "wake"})) is None
