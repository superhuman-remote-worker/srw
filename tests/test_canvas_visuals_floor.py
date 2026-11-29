"""The Canvas-visuals floor (canvas_native_visuals part 2, WP3).

It tells a Session when a chart on the Canvas is part of the answer. It is
there only when the Session can follow it (set_canvas, use_skill and the
charts page template in its frozen skills) and the expert has not switched it
off; it reaches every interactive family once and no worker or child prompt.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from shared.runtime.core import loader
from shared.runtime.core.loader import (
    CANVAS_VISUALS_FLOOR,
    canvas_visuals_system_floor,
    get_phase_system_prompt,
    load_agent_config_from_dict,
)

ROOT = Path(__file__).resolve().parents[1]
PROMPTS = ROOT / "config" / "prompts"
TOOLS = ["set_canvas", "get_canvas", "use_skill", "read_file"]
SKILLS = {
    "menu": [{"name": "charts", "description": "Charts."}],
    "files": {
        "charts": {
            "SKILL.md": "---\nname: charts\ndescription: Charts.\n---\n\nBody\n",
            "templates/chart.html": "<!doctype html>",
        }
    },
}
OLD_SKILLS = {
    "menu": SKILLS["menu"],
    "files": {"charts": {"SKILL.md": SKILLS["files"]["charts"]["SKILL.md"]}},
}
OPEN = "<canvas_visuals>"


def test_the_floor_needs_the_tools_the_template_and_the_switch():
    assert canvas_visuals_system_floor(TOOLS, SKILLS).startswith(OPEN)
    assert canvas_visuals_system_floor(["use_skill", "get_canvas"], SKILLS) == ""
    assert canvas_visuals_system_floor(["set_canvas", "get_canvas"], SKILLS) == ""
    assert canvas_visuals_system_floor(TOOLS, OLD_SKILLS) == ""
    assert canvas_visuals_system_floor(TOOLS, {"menu": []}) == ""
    assert canvas_visuals_system_floor(TOOLS, None) == ""
    assert canvas_visuals_system_floor(TOOLS, SKILLS, enabled=False) == ""


def test_the_get_canvas_sentence_needs_get_canvas():
    with_tool = canvas_visuals_system_floor(TOOLS, SKILLS)
    without = canvas_visuals_system_floor(["set_canvas", "use_skill"], SKILLS)
    assert "call get_canvas" in with_tool
    assert "get_canvas" not in without


def test_the_floor_names_the_skill_and_the_fields_without_shell_or_shouting():
    floor = canvas_visuals_system_floor(TOOLS, SKILLS)
    assert floor.count(OPEN) == 1 and floor.count("</canvas_visuals>") == 1
    assert floor.endswith("</canvas_visuals>")
    for needed in ("charts skill", "set_canvas", "template", "data", "answer first"):
        assert needed in floor
    lowered = floor.lower()
    for absent in ("shell", "run_command", "script", "must", "critical", "{", "}"):
        assert absent not in lowered, absent
    assert "{get_canvas}" in CANVAS_VISUALS_FLOOR  # the one format slot


def _session_config(**interactive):
    data = {"agent_id": "visuals", "display_name": "Visuals Test"}
    if interactive:
        data["interactive"] = interactive
    config = load_agent_config_from_dict(data)
    config.extra["_resolved_skills"] = SKILLS
    return config


SCAFFOLDS = sorted(PROMPTS.glob("systemprompt_interactive*.txt"))


def test_the_scaffold_list_covers_every_interactive_family():
    assert len(SCAFFOLDS) == 9, [p.name for p in SCAFFOLDS]


@pytest.mark.parametrize("scaffold", SCAFFOLDS, ids=lambda p: p.stem)
def test_every_interactive_scaffold_carries_the_floor_once(scaffold):
    config = _session_config()
    config.extra["_resolved_prompts"] = {
        "systemprompt_interactive": scaffold.read_text(encoding="utf-8"),
        "persona": "You are a test persona.",
    }

    prompt = get_phase_system_prompt(
        config, is_strategic=False, prompt_type="interactive", tool_names=TOOLS
    )

    assert prompt.count(OPEN) == 1
    assert prompt.index(OPEN) < prompt.index(loader._CURRENT_DATE_PREFIX)


def test_the_expert_switch_turns_it_off():
    config = _session_config(proactive_visuals=False)
    assert config.interactive.proactive_visuals is False
    prompt = get_phase_system_prompt(
        config, is_strategic=False, prompt_type="interactive", tool_names=TOOLS
    )
    assert OPEN not in prompt


def test_the_switch_survives_a_round_trip_through_the_frozen_config():
    config = _session_config(proactive_visuals=False)
    frozen = loader.serialize_resolved_config(config, model="gpt-4o")
    assert frozen["agent"]["interactive"]["proactive_visuals"] is False
    assert (
        loader.load_config_from_resolved(frozen).interactive.proactive_visuals is False
    )
    default = load_agent_config_from_dict({"agent_id": "a", "display_name": "A"})
    assert default.interactive.proactive_visuals is True


def test_a_session_from_before_the_template_gets_no_floor():
    config = _session_config()
    config.extra["_resolved_skills"] = OLD_SKILLS
    prompt = get_phase_system_prompt(
        config, is_strategic=False, prompt_type="interactive", tool_names=TOOLS
    )
    assert OPEN not in prompt


def test_worker_prompts_never_carry_it():
    config = _session_config()
    prompt = get_phase_system_prompt(
        config, is_strategic=False, prompt_type="systemprompt", tool_names=TOOLS
    )
    assert OPEN not in prompt


def test_the_bundled_charts_skill_carries_the_template_the_floor_needs():
    assert (
        ROOT / "config" / "skills" / "charts" / loader.CHART_PAGE_TEMPLATE_FILE
    ).is_file()


def test_the_base_config_turns_it_on():
    import yaml

    base = yaml.safe_load((ROOT / "config" / "expert_base.yaml").read_text())
    assert base["interactive"]["proactive_visuals"] is True
