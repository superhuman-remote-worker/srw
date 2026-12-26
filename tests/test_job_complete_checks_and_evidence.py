"""What the agent checked, and the files that show it, travel with the result.

``job_complete`` takes ``checks`` and ``evidence``. Every provider's schema
must name their fields, a malformed entry must never cost the completion, and
both must reach the freeze payload, also after a restart.

Design: knowledge-base/knowledge/features/job_result_page.md §2 and §4.
"""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest
from langchain_core.utils.function_calling import convert_to_openai_tool

from agent.tools.core.completion_items import (
    DETAIL_CHARS,
    MAX_CHECK_FILES,
    MAX_CHECKS,
    MAX_EVIDENCE,
    TITLE_CHARS,
    normalize_checks,
    normalize_evidence,
)
from agent.tools.core.job import (
    _deliverable_problem_refused,
    _final_phase_data,
    create_job_tools,
    seed_final_phase_data,
)
from agent.tools.description_manager import apply_job_complete_description
from tests._job_without_phases_harness import (
    DIRECT_TASK_TOOLS,
    PHASED_TOOLS,
    build_job,
    job_complete_call,
)
from tests._tool_invoke import invoke_tool

JOB_ID = "job-with-checks"
OUTCOMES = {"completion": {"outcomes": ["wake", "no_wake"]}}

CHECKS = [
    {
        "title": "Renders at phone width",
        "status": "passed",
        "detail": "Looked at it at 390 px",
        "evidence": ["evidence/phone.png"],
    },
    {"title": "Works in Safari", "status": "not_checked"},
]
EVIDENCE = [{"source": "evidence/phone.png", "label": "Phone width"}]


@pytest.fixture(autouse=True)
def _clean_caches():
    _final_phase_data.clear()
    _deliverable_problem_refused.clear()
    yield
    _final_phase_data.clear()
    _deliverable_problem_refused.clear()


def _job_complete(config=None, tool_names=DIRECT_TASK_TOOLS, client=None):
    context = MagicMock()
    context.job_id = JOB_ID
    context.config = config or {}
    context.has_workspace.return_value = True
    context.has_todo.return_value = False
    context.orchestrator_client = client
    context.subagent_runtime = None
    context._resolved_tool_names = list(tool_names)
    return create_job_tools(context)[1]


def _variants():
    """Every form of the tool a model can be bound to."""
    plain, outcomes = _job_complete(), _job_complete(OUTCOMES)
    (direct,) = apply_job_complete_description([plain], DIRECT_TASK_TOOLS)
    return {"plain": plain, "outcomes": outcomes, "without_todo_tool": direct}


def _item(parameters: dict, name: str) -> dict:
    """The item schema of a list argument, through its ``| null``."""
    schema = parameters["properties"][name]
    if "anyOf" in schema:
        schema = next(s for s in schema["anyOf"] if s.get("type") == "array")
    return schema["items"]


class TestTheSchemaAModelSees:
    """A ``Dict[str, str]`` item has no ``properties``: the model saw no field
    names, and a strict schema allowed nothing but ``{}``."""

    @pytest.mark.parametrize("variant", ["plain", "outcomes", "without_todo_tool"])
    @pytest.mark.parametrize("wire", ["openai", "openai_strict", "anthropic"])
    def test_the_fields_are_named(self, variant, wire):
        tool = _variants()[variant]
        if wire == "anthropic":
            from langchain_anthropic.chat_models import convert_to_anthropic_tool

            converted = convert_to_anthropic_tool(tool)
            assert "strict" not in converted
            parameters = converted["input_schema"]
        else:
            strict = True if wire == "openai_strict" else None
            parameters = convert_to_openai_tool(tool, strict=strict)["function"][
                "parameters"
            ]

        check = _item(parameters, "checks")
        assert list(check["properties"]) == ["title", "status", "detail", "evidence"]
        assert check["properties"]["status"]["enum"] == [
            "passed",
            "failed",
            "not_checked",
        ]

        evidence = _item(parameters, "evidence")
        assert list(evidence["properties"]) == ["source", "label", "kind", "media_type"]

        for item, needed in ((check, ["title", "status"]), (evidence, ["source"])):
            if wire == "openai_strict":
                # Newer converters require every field here, as OpenAI does.
                assert set(needed) <= set(item["required"])
            else:
                assert item["required"] == needed
            # So a field with nothing to say takes null, and none is made up.
            takes_null = [
                name
                for name, field in item["properties"].items()
                if {"type": "null"} in field.get("anyOf", [])
            ]
            assert takes_null == [n for n in item["properties"] if n not in needed]

    def test_both_arguments_are_optional(self):
        for tool in _variants().values():
            required = tool.tool_call_schema.model_json_schema()["required"]
            assert "checks" not in required and "evidence" not in required


class TestWrongShapesAreRepaired:
    @pytest.mark.parametrize(
        "given,expected",
        [
            (None, []),
            ("", []),
            (7, []),
            ([], []),
            ([{}, None, [], {"status": "passed"}], []),
            ("Tests ran", [{"title": "Tests ran", "status": "not_checked"}]),
            (["Tests ran"], [{"title": "Tests ran", "status": "not_checked"}]),
            (
                '[{"title": "Build", "status": "passed"}]',
                [{"title": "Build", "status": "passed"}],
            ),
            (
                {"title": "Build", "status": "failed"},
                [{"title": "Build", "status": "failed"}],
            ),
            (
                [{"title": "Build", "status": " PASS "}],
                [{"title": "Build", "status": "passed"}],
            ),
            (
                [{"title": "Build", "status": True}],
                [{"title": "Build", "status": "passed"}],
            ),
            (
                [{"title": "Build", "status": "Failure"}],
                [{"title": "Build", "status": "failed"}],
            ),
            (
                [{"title": "UI", "status": "failed", "detail": None, "evidence": None}],
                [{"title": "UI", "status": "failed"}],
            ),
            # Neither may turn into a claim that it passed.
            ([{"title": "Build"}], [{"title": "Build", "status": "not_checked"}]),
            (
                [{"title": "Build", "status": "mostly"}],
                [{"title": "Build", "status": "not_checked"}],
            ),
            (
                [{"title": "UI", "status": "passed", "evidence": "evidence/a.png"}],
                [{"title": "UI", "status": "passed", "evidence": ["evidence/a.png"]}],
            ),
            (
                [
                    {
                        "title": "UI",
                        "status": "passed",
                        "evidence": [{"source": "evidence/a.png"}, 3, ""],
                    }
                ],
                [{"title": "UI", "status": "passed", "evidence": ["evidence/a.png"]}],
            ),
            (
                [{"detail": "npm test: 12 passed", "status": "passed"}],
                [
                    {
                        "title": "npm test: 12 passed",
                        "status": "passed",
                        "detail": "npm test: 12 passed",
                    }
                ],
            ),
        ],
    )
    def test_checks(self, given, expected):
        assert normalize_checks(given) == expected

    @pytest.mark.parametrize(
        "given,expected",
        [
            (None, []),
            ([{}, {"kind": "screenshot"}], []),
            ("evidence/a.png", [{"source": "evidence/a.png"}]),
            (["evidence/a.png"], [{"source": "evidence/a.png"}]),
            ({"path": " evidence/a.png "}, [{"source": "evidence/a.png"}]),
            (
                [
                    {
                        "kind": "test_report",
                        "label": "Tests",
                        "media_type": "text/plain",
                        "source": "output/tests.txt",
                    }
                ],
                [
                    {
                        "kind": "test_report",
                        "label": "Tests",
                        "media_type": "text/plain",
                        "source": "output/tests.txt",
                    }
                ],
            ),
            (
                [{"source": "a.png", "label": None, "kind": None, "media_type": None}],
                [{"source": "a.png"}],
            ),
            # Claimed without a file: kept, so the gap is on record.
            ([{"label": "Dark mode"}], [{"source": "", "label": "Dark mode"}]),
        ],
    )
    def test_evidence(self, given, expected):
        assert normalize_evidence(given) == expected

    def test_bounds(self):
        long = "x" * 5000
        checks = normalize_checks(
            [
                {
                    "title": long,
                    "status": "passed",
                    "evidence": ["a.png"] * 50 + [long],
                }
            ]
            * 50
        )
        assert len(checks) == MAX_CHECKS
        assert len(checks[0]["title"]) == TITLE_CHARS
        assert len(checks[0]["detail"]) == DETAIL_CHARS
        assert len(checks[0]["evidence"]) == MAX_CHECK_FILES
        # A cut path would name another file, so it is dropped instead.
        assert normalize_checks([{"title": "t", "evidence": [long]}]) == [
            {"title": "t", "status": "not_checked"}
        ]
        assert len(normalize_evidence(["a.png"] * 99)) == MAX_EVIDENCE

    def test_a_failed_check_survives_the_cap(self):
        checks = [{"title": f"c{i}", "status": "passed"} for i in range(MAX_CHECKS + 9)]
        checks[-2] = {"title": "payment", "status": "failed"}

        kept = [check["title"] for check in normalize_checks(checks)]

        assert kept == [*(f"c{i}" for i in range(MAX_CHECKS - 1)), "payment"]

    def test_a_cut_leaves_no_half_of_a_secret(self):
        """The server redacts too, but a key cut here has lost its end marker."""
        key = f"-----BEGIN PRIVATE KEY-----\n{'QUJD' * 400}\n-----END PRIVATE KEY-----"
        token = "ghp_" + "a1B2" * 9
        (check,) = normalize_checks([{"title": "x" * 180 + f" {token}", "detail": key}])
        (item,) = normalize_evidence([{"source": "a.png", "label": "x" * 190 + key}])

        assert check["detail"] == "[REDACTED]"
        assert "ghp_" not in check["title"] and len(check["title"]) <= TITLE_CHARS
        assert "BEGIN" not in item["label"]
        # What fits is handed over as it was written.
        assert normalize_checks([{"title": f"used {token}"}])[0]["title"].endswith("B2")


class TestTheCall:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("config", [None, OUTCOMES], ids=["plain", "outcomes"])
    @pytest.mark.parametrize("tools", [DIRECT_TASK_TOOLS, PHASED_TOOLS])
    async def test_both_are_kept_with_the_decision(self, config, tools):
        extra = {"outcome": "wake"} if config else {}

        result = await invoke_tool(
            _job_complete(config, tools),
            {
                "summary": "Done.",
                "deliverables": [],
                "checks": CHECKS,
                "evidence": EVIDENCE,
                **extra,
            },
        )

        assert "Checks: 1 passed, 1 not checked" in result
        assert _final_phase_data[JOB_ID]["checks"] == CHECKS
        assert _final_phase_data[JOB_ID]["evidence"] == EVIDENCE

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "junk", ["Tests ran", 7, {"a": 1}, [[1]], [{"title": {"x": 1}}], [None]]
    )
    async def test_junk_never_costs_the_completion(self, junk):
        result = await invoke_tool(
            _job_complete(),
            {"summary": "Done.", "deliverables": [], "checks": junk, "evidence": junk},
        )
        assert result.startswith("Job marked as complete.")

    @pytest.mark.asyncio
    async def test_without_them_nothing_is_added(self):
        result = await invoke_tool(
            _job_complete(), {"summary": "Done.", "deliverables": []}
        )
        assert "Checks" not in result
        assert not {"checks", "evidence"} & set(_final_phase_data[JOB_ID])


class TestTheFreeze:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("autonomy", ["full", "review"])
    @pytest.mark.parametrize("tools", [DIRECT_TASK_TOOLS, PHASED_TOOLS])
    async def test_both_reach_the_completion_payload(self, tmp_path, autonomy, tools):
        job = build_job(
            tmp_path,
            [job_complete_call(checks=CHECKS, evidence=EVIDENCE)],
            autonomy=autonomy,
            tool_names=tools,
        )

        out = await job.start()

        assert out["freeze_data"]["checks"] == CHECKS
        assert out["freeze_data"]["evidence"] == EVIDENCE
        reported = out["completion_report_payload"]["freeze_data"]
        assert reported["checks"] == CHECKS


#: What the orchestrator's journal gives back: it keeps no evidence and no checks.
JOURNALED = {
    "tool_call_id": "call-1",
    "summary": "Done.",
    "deliverables": [],
    "confidence": 0.9,
    "job_id": JOB_ID,
}
CHECKPOINTED = {
    **JOURNALED,
    "evidence": EVIDENCE,
    "checks": CHECKS,
    "deliverable_warnings": ["Deliverable 'a.md' does not exist"],
}


class TestARestartBeforeTheFreeze:
    def test_the_checkpoint_fills_what_the_journal_leaves_out(self):
        seed_final_phase_data(JOB_ID, JOURNALED, CHECKPOINTED)
        assert _final_phase_data[JOB_ID] == CHECKPOINTED

    @pytest.mark.parametrize(
        "checkpointed",
        [None, {}, "text", {**CHECKPOINTED, "tool_call_id": "call-0"}],
        ids=["none", "empty", "not_a_dict", "another_call"],
    )
    def test_nothing_is_taken_from_anything_else(self, checkpointed):
        seed_final_phase_data(JOB_ID, JOURNALED, checkpointed)
        assert _final_phase_data[JOB_ID] == JOURNALED

    @pytest.mark.asyncio
    async def test_the_same_call_run_again_brings_them_back(self):
        # The process died after the journal write and before the checkpoint:
        # LangGraph runs the pending call again, on a cache seeded without them.
        seed_final_phase_data(JOB_ID, JOURNALED)

        result = await invoke_tool(
            _job_complete(),
            {
                "summary": "Done.",
                "deliverables": [],
                "checks": CHECKS,
                "evidence": EVIDENCE,
            },
            call_id="call-1",
        )

        assert "already marked as complete" in result
        assert _final_phase_data[JOB_ID] == {
            **JOURNALED,
            "checks": CHECKS,
            "evidence": EVIDENCE,
        }

    @pytest.mark.asyncio
    async def test_another_call_does_not_change_the_decision(self):
        seed_final_phase_data(JOB_ID, JOURNALED)

        await invoke_tool(
            _job_complete(),
            {"summary": "Done.", "deliverables": [], "checks": CHECKS},
            call_id="call-2",
        )

        assert _final_phase_data[JOB_ID] == JOURNALED
