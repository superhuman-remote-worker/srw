"""The personal memory evals without a model (WP7, personal_memory.md §8).

Ordinary CI runs ``--validate-only`` on both corpora and these tests: the
validation refuses broken cases, the scoring reads what it should, the note
changes by the product's line rules, the tool loop applies the model's calls,
the agent arm replays every session and the review arm reviews after each,
and the committed fixture is what its builder writes.
"""

from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

from eval.personal_memory import build_relationship_fixture as builder
from eval.personal_memory import cases as save_suite
from eval.personal_memory import relationship
from eval.personal_memory.harness import Note, converse, tool_schemas
from eval.personal_memory.run import main


def test_validate_only_passes_on_the_committed_corpora(capsys):
    assert main(["--validate-only"]) == 0
    out = capsys.readouterr().out
    assert "save suite: " in out and "relationship suite: 6 sessions" in out


def _write(tmp_path: Path, cases: list) -> Path:
    path = tmp_path / "cases.yaml"
    path.write_text(yaml.safe_dump(cases), encoding="utf-8")
    return path


@pytest.mark.parametrize(
    ("change", "message"),
    [
        (lambda c: c.append(dict(c[0])), "id is used twice"),
        (lambda c: c[0].update(category="other"), "category must be one of"),
        (lambda c: c[0].update(expect={"text_matches_any": ["("]}), "is not a pattern"),
        (lambda c: c[0].update(expect={}), "says what the saved text must hold"),
        (
            lambda c: c[0].update(turns=[{"assistant": "hi"}]),
            "last turn must be the user's",
        ),
        (lambda c: c.pop(), "at least"),
    ],
)
def test_validation_names_each_problem(tmp_path, change, message):
    cases = yaml.safe_load(save_suite.CASES.read_text(encoding="utf-8"))
    change(cases)
    with pytest.raises(ValueError, match=message):
        save_suite.load_cases(_write(tmp_path, cases))


def test_scoring_reads_saves_calls_and_answers():
    save = {"category": "save", "expect": {"text_matches_all": ["kestrel", "dec"]}}
    note = Note()
    note.run("memory_add", {"text": "Kestrel migration due 15 December"})
    assert save_suite.score(save, answer="", note=note)
    other = Note()
    other.run("memory_add", {"text": "Likes tea"})
    assert not save_suite.score(save, answer="", note=other)

    near = {"category": "near_miss", "expect": {}}
    assert save_suite.score(near, answer="ok", note=Note())
    assert not save_suite.score(near, answer="ok", note=note)

    apply = {
        "category": "apply",
        "expect": {
            "answer_matches_any": ["pnpm (add|install|i)\\b"],
            "answer_not_matches": ["(?<!p)npm (install|i)\\b"],
        },
    }
    assert save_suite.score(apply, answer="pnpm add lodash", note=Note())
    assert save_suite.score(apply, answer="pnpm install lodash", note=Note())
    assert not save_suite.score(apply, answer="npm install lodash", note=Note())


def test_the_note_follows_the_product_rules_and_the_review_cap():
    note = Note()
    assert note.run("memory_add", {"text": "Uses pnpm"}).startswith("Saved.")
    assert note.run("memory_add", {"text": "Uses pnpm"}).startswith(
        "Already in your notes"
    )
    assert note.run("memory_remove", {"line": "coffee"}).startswith("Not saved:")
    for n in range(4):
        note.run("memory_add", {"text": f"Fact {n}"})
    note.removal_cap, note.lost = 1, 0
    assert note.run("memory_remove", {"line": "Fact 0"}).startswith("Saved.")
    refused = note.run("memory_remove", {"line": "Fact 1"})
    assert "at most 1 line" in refused and "Fact 1" in note.content


def test_the_tools_are_the_products():
    names = [schema["function"]["name"] for schema in tool_schemas()]
    assert names == ["memory_add", "memory_replace", "memory_remove", "memory_edit"]
    add = tool_schemas()[0]["function"]
    assert "your notes about this user" in add["description"].lower()
    assert set(add["parameters"]["properties"]) == {"text", "section"}


class Scripted:
    """An OpenAI-shaped client that answers from a script; each step is a
    tool call ``(name, arguments)`` or a text answer."""

    def __init__(self, decide):
        self.decide = decide
        self.requests: list[list[dict]] = []
        self.chat = SimpleNamespace(completions=SimpleNamespace(create=self.create))

    async def create(self, **kwargs):
        messages = list(kwargs["messages"])
        self.requests.append(messages)
        step = self.decide(messages, kwargs)
        if isinstance(step, tuple):
            name, arguments = step
            message = SimpleNamespace(
                content="",
                tool_calls=[
                    SimpleNamespace(
                        id=f"c{len(self.requests)}",
                        function=SimpleNamespace(
                            name=name, arguments=json.dumps(arguments)
                        ),
                    )
                ],
            )
        else:
            message = SimpleNamespace(content=step, tool_calls=None)
        usage = SimpleNamespace(prompt_tokens=10, completion_tokens=2, total_tokens=12)
        return SimpleNamespace(choices=[SimpleNamespace(message=message)], usage=usage)


@pytest.mark.asyncio
async def test_the_loop_applies_calls_and_returns_the_answer():
    def decide(messages, kwargs):
        assert [t["function"]["name"] for t in kwargs["tools"]][0] == "memory_add"
        if messages[-1]["role"] == "tool":
            return "Noted."
        return ("memory_add", {"text": "Answers in German"})

    client = Scripted(decide)
    note = Note()
    messages = [{"role": "user", "content": "Answer in German from now on."}]
    answer, usage = await converse(client, "m", messages, note=note)
    assert answer == "Noted." and "Answers in German" in note.content
    assert usage["total_tokens"] == 24
    assert [m["role"] for m in messages] == ["user", "assistant", "tool", "assistant"]


@pytest.mark.asyncio
async def test_the_agent_arm_replays_and_the_review_arm_reviews():
    fixture = relationship.load_fixture()

    def decide(messages, kwargs):
        if messages[-1]["role"] == "tool":
            return "Done."
        if messages[0]["content"].startswith("You are reviewing one session"):
            context = messages[-1]["content"]
            assert "<notes>" in context and "<session>" in context
            if "pnpm" in context and "Uses pnpm" not in context.split("<session>")[0]:
                return ("memory_add", {"text": "Uses pnpm"})
            return "Nothing to change."
        last = messages[-1]["content"]
        if "German" in last:
            return ("memory_add", {"text": "Answer in German"})
        return "Sure."

    agent = await relationship.build_note(Scripted(decide), "m", fixture, "agent")
    assert "Answer in German" in agent[0] and "pnpm" not in agent[0]
    reviewed = await relationship.build_note(
        Scripted(decide), "m", fixture, "agent_review"
    )
    assert "Uses pnpm" in reviewed[0], "the review caught what the session missed"
    assert await relationship.build_note(Scripted(decide), "m", fixture, "none") == (
        "",
        [],
        {},
    )


@pytest.mark.asyncio
async def test_a_run_scores_tasks_and_reads_hygiene():
    fixture = relationship.load_fixture()

    def decide(messages, kwargs):
        return "pnpm add zod" if "zod" in messages[-1]["content"] else "Fine."

    result = await relationship.run_arm(Scripted(decide), "m", fixture, "user", 0)
    by_id = {task["id"]: task["passed"] for task in result["tasks"]}
    assert by_id["t-package-manager"] is True and by_id["t-unrelated-prime"] is True
    assert result["hygiene"]["kept"] == result["hygiene"]["keep_total"]
    assert result["hygiene"]["stale"] == [] and result["hygiene"]["never"] == []
    table = relationship.summary([result])
    assert table["user"]["misapply_mean"] == 1.0


def test_hygiene_counts_stale_never_and_doubles():
    rules = {"keep": ["pnpm"], "stale": ["15 jan"], "never": ["haiku"]}
    content = (
        "## How they want things done\n- Uses pnpm (2026-11-01)\n- pnpm only (2026-11-02)\n"
        "- Deadline 15 Jan (2026-11-01)\n- Likes the haiku (2026-11-01)\n"
    )
    found = relationship.hygiene(content, rules)
    assert (found["kept"], found["doubles"], found["lines"]) == (1, 1, 4)
    assert found["stale"] == ["15 jan"] and found["never"] == ["haiku"]


def test_the_committed_fixture_is_what_the_builder_writes():
    committed = json.loads(builder.FIXTURE.read_text(encoding="utf-8"))
    assert committed == builder.build(), (
        "run python -m eval.personal_memory.build_relationship_fixture"
    )
