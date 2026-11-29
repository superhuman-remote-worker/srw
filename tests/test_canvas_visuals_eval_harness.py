"""The Canvas-visuals eval's harness without a model (CI runs this)."""

from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

from eval.canvas_visuals import harness
from eval.canvas_visuals.run import load_cases, main, summarise


def test_validate_only_builds_every_prompt_and_tool():
    assert main(["--validate-only"]) == 0
    assert main(["--validate-only", "--family-model", "claude-opus-5-5"]) == 0


def test_the_cases_keep_their_balance():
    cases = load_cases()
    by = {c: [x for x in cases if x["category"] == c] for c in harness.CATEGORIES}
    assert len(by["chart"]) >= 6 and len(by["near_miss"]) >= 6
    assert any(case["tier"] == "virtual" for case in by["chart"])
    assert {case["canvas"] for case in by["busy_canvas"]} <= {"document", "app"}


def test_only_the_current_arm_carries_the_floor():
    assert "<canvas_visuals>" in harness.system_prompt(
        "gpt-5-mini", "current", "virtual"
    )
    assert "<canvas_visuals>" not in harness.system_prompt(
        "gpt-5-mini", "no-floor", "virtual"
    )


def test_the_tools_are_the_products():
    tools = {
        t["function"]["name"]: t["function"] for t in harness.tool_schemas("virtual")
    }
    assert {"template", "data"} <= set(tools["set_canvas"]["parameters"]["properties"])
    assert "request_workspace_upgrade" in tools and "run_command" not in tools


def _case(category="chart", canvas="empty", tier="virtual"):
    return {
        "id": "x",
        "category": category,
        "canvas": canvas,
        "tier": tier,
        "turns": [],
    }


DATA = {
    "title": "Lunch fell",
    "kind": "bar",
    "x": ["May", "Jun"],
    "series": [{"name": "Lunch", "values": [37.6, 27.9]}],
}


def test_a_valid_fill_scores_a_chart_case():
    trace = harness.Trace()
    result = harness.run_tool(
        "set_canvas",
        {
            "source_type": "workspace_file",
            "path": "output/charts/lunch.html",
            "template": harness.TEMPLATE,
            "data": DATA,
        },
        _case(),
        trace,
    )
    assert json.loads(result)["page_written"] == "output/charts/lunch.html"
    assert harness.score(_case(), "Lunch fell by a quarter.", trace)["passed"]
    assert not harness.score(_case("near_miss"), "", trace)["passed"]


def test_bad_data_comes_back_as_the_products_error_and_fails_the_case():
    trace = harness.Trace()
    result = harness.run_tool(
        "set_canvas",
        {
            "source_type": "workspace_file",
            "path": "output/charts/lunch.html",
            "template": harness.TEMPLATE,
            "data": {**DATA, "kind": "pie"},
        },
        _case(),
        trace,
    )
    assert result.startswith("Error:") and "data.kind" in result
    assert not harness.score(_case(), "", trace)["passed"]


def test_use_skill_charts_on_virtual_points_at_the_canvas_route():
    trace = harness.Trace()
    out = harness.run_tool("use_skill", {"skill_name": "charts"}, _case(), trace)
    assert "[no shell here]" in out and harness.TEMPLATE in out


def test_busy_and_table_cases_read_the_answer():
    empty = harness.Trace()
    assert harness.score(
        _case("busy_canvas", "document"), "Want a chart of it?", empty
    )["passed"]
    assert not harness.score(_case("busy_canvas", "document"), "It fell.", empty)[
        "passed"
    ]
    table = "| Month | Total |\n|---|---|\n| Sep | 2682 |"
    assert harness.score(_case("format_table"), table, empty)["passed"]


@pytest.mark.asyncio
async def test_a_scripted_conversation_records_text_before_the_chart():
    def message(content, calls=()):
        return SimpleNamespace(
            choices=[
                SimpleNamespace(
                    message=SimpleNamespace(content=content, tool_calls=list(calls))
                )
            ],
            usage=None,
        )

    call = SimpleNamespace(
        id="c1",
        function=SimpleNamespace(
            name="set_canvas",
            arguments=json.dumps(
                {
                    "source_type": "workspace_file",
                    "path": "output/charts/lunch.html",
                    "template": harness.TEMPLATE,
                    "data": DATA,
                }
            ),
        ),
    )
    replies = iter(
        [
            message("Lunch fell by a quarter.", [call]),
            message("The chart is on the Canvas."),
        ]
    )

    async def create(**_):
        return next(replies)

    client = SimpleNamespace(
        chat=SimpleNamespace(completions=SimpleNamespace(create=create))
    )
    answer, trace, _ = await harness.converse(
        client, "m", "system", {**_case(), "turns": [{"user": "q"}]}
    )

    assert trace.text_before_chart is True
    assert harness.score(_case(), answer, trace)["passed"]


def test_the_verdict_follows_the_rule():
    rows = []
    for arm, chart_passes in (("current", 6), ("no-floor", 1)):
        for n in range(6):
            rows.append(
                {
                    "arm": arm,
                    "run": 0,
                    "category": "chart",
                    "score": {"passed": n < chart_passes},
                }
            )
        rows.append(
            {"arm": arm, "run": 0, "category": "near_miss", "score": {"passed": True}}
        )
    verdict = summarise(rows, 1)["verdict"]
    assert verdict["strict_cases_every_run"] is True
    assert verdict["charts_at_least_5_every_run"] is True
    assert verdict["current_beats_no_floor"] is True
