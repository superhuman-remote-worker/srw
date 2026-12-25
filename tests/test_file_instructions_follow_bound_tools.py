"""File instructions require a bound tool; existing file and phase text stays exact."""

from pathlib import Path
import hashlib
import json

import pytest

from shared.runtime.core.loader import render_instruction_content

ROOT = Path(__file__).resolve().parents[1]
PROMPTS = sorted((ROOT / "config/prompts").glob("systemprompt*.txt"))
FILES = [
    ROOT / "config/templates/direct_task_instructions.md",
    ROOT / "config/skills/direct-task/SKILL.md",
    *PROMPTS,
]


@pytest.mark.parametrize("path", FILES, ids=lambda p: p.name)
@pytest.mark.parametrize("tools", [["job_complete"], ["job_complete", "kb_write"]])
def test_no_files_are_promised_or_required_without_file_tools(path, tools):
    text = render_instruction_content(path.read_text(), tools, origin=str(path))
    assert "Read it first." not in text
    assert "Read tools/" not in text
    assert "write what must not be lost to a file" not in text
    if path.name == "direct_task_instructions.md":
        assert "Put the result in your closing summary." in text
        assert "output/" not in text
    if path.parent.name == "direct-task":
        assert "empty `deliverables` list" in text


GOLDEN = json.loads((ROOT / "tests/fixtures/file_instruction_digests.json").read_text())
CASES = [
    (profile, path, digest)
    for profile, paths in GOLDEN["digests"].items()
    for path, digest in paths.items()
]


@pytest.mark.parametrize("profile,path,digest", CASES)
def test_file_and_phased_text_stays_byte_identical(profile, path, digest):
    text = render_instruction_content(
        (ROOT / path).read_text(), GOLDEN["profiles"][profile], origin=path
    )
    assert hashlib.sha256(text.encode()).hexdigest() == digest
