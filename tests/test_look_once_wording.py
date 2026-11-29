"""One look, then deliver (canvas_native_visuals part 5, WP1).

The office skills, the render scripts and the prompts of the three families
that drove the look loops say: look once, fix what is wrong, re-render, look
only at what you changed, deliver. No counter; the wording is the fix.
"""

from __future__ import annotations

import re
import types
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SKILLS = ROOT / "config" / "skills"
PROMPTS = ROOT / "config" / "prompts"
BOUNDED = "look only at"

OLD_LOOP_PHRASES = (
    "Two or three rounds is normal",
    "until a page you would send to a customer",
    "LOOK NOW",
    "Look at every page",
    "Look at every slide",
    "look at every result",
    "Fix and save again",
    "correct visible defects",
    "Correct visible defects",
)


@pytest.mark.parametrize("skill", ["charts", "pdf-report", "slides", "document"])
def test_the_office_skills_bound_the_look(skill):
    text = " ".join((SKILLS / skill / "SKILL.md").read_text(encoding="utf-8").split())
    assert BOUNDED in text, skill
    assert "first render usually has a few real issues" in text, skill
    for phrase in OLD_LOOP_PHRASES:
        assert phrase not in text, (skill, phrase)


def test_nothing_under_config_drives_an_open_ended_look():
    for path in list(SKILLS.rglob("*.md")) + list(SKILLS.rglob("*.py")):
        text = " ".join(path.read_text(encoding="utf-8").split())
        for phrase in OLD_LOOP_PHRASES:
            assert phrase not in text, (path.relative_to(ROOT), phrase)


def test_no_office_skill_points_at_a_cdn():
    for skill_md in SKILLS.glob("*/SKILL.md"):
        text = skill_md.read_text(encoding="utf-8")
        assert "<script src" not in text, skill_md
        assert "https://cdn" not in text, skill_md


def test_the_family_prompts_look_once():
    changed = [
        f"{kind}{family}.txt"
        for family in ("glm_5_3", "kimi_k3", "muse_spark_1_3")
        for kind in ("systemprompt_", "systemprompt_interactive_", "persona_")
    ]
    for name in changed:
        text = (PROMPTS / name).read_text(encoding="utf-8")
        assert "look once at" in text, name
        assert "look only at what you changed, and deliver" in text, name
    for path in PROMPTS.glob("*.txt"):
        text = path.read_text(encoding="utf-8")
        assert not re.search(r"[Cc]orrect visible defects", text), path.name


def _render_pages_module():
    script = SKILLS / "pdf-report" / "scripts" / "render_pages.py"
    module = types.ModuleType("render_pages_under_test")
    module.__file__ = str(script)
    # Executed from source so no __pycache__ lands in the skill folder.
    exec(
        compile(script.read_text(encoding="utf-8"), str(script), "exec"),
        module.__dict__,
    )
    return module


def test_look_hint_says_what_to_look_at_and_when_to_stop():
    look_hint = _render_pages_module().look_hint
    pages = [Path(".render/r.pdf/page-1.png"), Path(".render/r.pdf/sheet.png")]

    warned = look_hint(pages, ["overflow: table"])
    clean = look_hint(pages, [])
    unchecked = look_hint(pages)
    single = look_hint([Path(".render/x/page-1.png")], [])

    assert warned.startswith("Fix the 1 WARNING line(s) above first")
    assert clean.startswith("No layout warnings. Look once at .render/r.pdf/sheet.png")
    assert "look only at the pages you changed, then deliver" in clean
    assert unchecked.startswith("Look once at .render/r.pdf/sheet.png")
    assert single.startswith("No layout warnings. Look once at .render/x/page-1.png")
    for text in (warned, clean, unchecked, single):
        assert "LOOK NOW" not in text


def test_the_render_scripts_print_the_page_paths_and_pass_their_warnings():
    pdf = (SKILLS / "pdf-report" / "scripts" / "render_pdf.py").read_text(
        encoding="utf-8"
    )
    deck = (SKILLS / "slides" / "scripts" / "render_deck.py").read_text(
        encoding="utf-8"
    )
    assert "print(look_hint(pages, warnings))" in pdf
    assert "for p in pages:\n            print(p)" in pdf
    assert "print(look_hint(images, flagged))" in deck
