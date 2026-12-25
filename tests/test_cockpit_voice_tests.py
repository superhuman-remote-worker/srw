"""What the Cockpit's two tests of a voice in writing are built and tested with.

``fixtures/voice-tests.json`` is the answer of ``GET /api/experts/voice-tests``:
the Cockpit's browser gate reads it. When this fails after a change of the
examples, make it again with ``UPDATE_COCKPIT_FIXTURES=1``.

The Cockpit says in its own languages what the gateway sends as a code, so a new
code fails here until somebody has written it.
"""

from __future__ import annotations

import ast
import json
import os
from pathlib import Path

import pytest

from orchestrator.services.live.tryout import examples
from shared.live_voice.tryout import MARKS, MAX_RUNS, NOT_TESTED, RUNS, STEPS
from voice_gateway import judge, tryouts
from voice_gateway.engines.cascade import failures

COCKPIT = Path(__file__).resolve().parents[1] / "cockpit" / "src"
FIXTURE = COCKPIT / "app/core/models/fixtures/voice-tests.json"


def test_the_fixture_is_what_the_route_answers():
    answer = {"examples": examples(), "runs": RUNS, "max_runs": MAX_RUNS}
    if os.environ.get("UPDATE_COCKPIT_FIXTURES") == "1":
        FIXTURE.write_text(json.dumps(answer, ensure_ascii=False, indent=2) + "\n")
    assert json.loads(FIXTURE.read_text()) == answer


def _codes(module, function: str) -> set[str]:
    """What a function of the judge adds to its list of faults."""
    tree = ast.parse(Path(module.__file__).read_text())
    [body] = [
        node
        for node in tree.body
        if isinstance(node, ast.FunctionDef) and node.name == function
    ]
    added = {
        node.args[0].value
        for node in ast.walk(body)
        if isinstance(node, ast.Call)
        and getattr(node.func, "attr", "") == "append"
        and isinstance(node.args[0], ast.Constant)
    }
    named = {
        value.value
        for node in ast.walk(body)
        if isinstance(node, ast.Dict)
        for key, value in zip(node.keys, node.values, strict=True)
        if getattr(key, "value", "") == "code"
    }
    return added | named


@pytest.mark.parametrize("language", ["en", "de-DE"])
def test_the_cockpit_knows_every_code_in_its_languages(language):
    words = json.loads((COCKPIT / f"assets/i18n/{language}.json").read_text())
    words = words["voicePipelines"]
    test, check, text = words["test"], words["check"], words["tryText"]
    assert set(test["failed"]) == set(test["todo"]) == set(failures.WORDS)
    assert set(test["part"]) == {
        part for parts in NOT_TESTED.values() for part in parts
    }
    ended = {tryouts.CALL, tryouts.TIME, tryouts.VOICE_FAILED, tryouts.STOPPED}
    assert set(test["ended"]) == {*ended, "here"}
    assert set(check["step"]) == set(STEPS)
    assert set(text["rule"]) == set(MARKS)
    assert set(text["got"]) == {judge.HANDED_OVER, judge.ANSWERED, judge.SILENT}
    why, wording = _codes(judge, "judge"), _codes(judge, "wording")
    assert len(why) == 5 and len(wording) == 3
    assert set(text["why"]) == why
    assert set(text["remark"]) == wording | _codes(judge, "relay_wording")
