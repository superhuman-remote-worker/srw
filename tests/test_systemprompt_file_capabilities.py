"""File directions follow bound capabilities; full-tool text stays unchanged."""

import hashlib
import json
from pathlib import Path
import re

import pytest

from shared.runtime.core.loader import render_instruction_content

PROMPTS = Path(__file__).resolve().parents[1] / "config" / "prompts"
SOURCES = sorted(PROMPTS.glob("systemprompt*.txt"))
# Digests of the pre-fix renders, including interactive and child scaffolds.
BASELINE = json.loads(
    (
        Path(__file__).parent / "fixtures" / "systemprompt_full_tools_sha256.json"
    ).read_text()
)


@pytest.mark.parametrize("path", SOURCES, ids=lambda p: p.name)
def test_no_file_tools_never_direct_file_reads_or_writes(path):
    rendered = render_instruction_content(
        path.read_text(), ["job_complete", "send_message"]
    )
    for forbidden in (
        "notes/",
        "Use workspace files",
        "Read each output file",
        "Read files before",
        "Verify file paths",
        "Verify that paths",
        "Verify that file paths",
        "Inspect the relevant files",
        "durable workspace notes",
        "call:read_file",
        "call:search_files",
        "Read it first",
        "Read tools/",
        "write what must not be lost",
    ):
        assert forbidden not in rendered, (path.name, forbidden)


@pytest.mark.parametrize("path", SOURCES, ids=lambda p: p.name)
def test_run_command_alone_keeps_applicable_file_directions(path):
    rendered = render_instruction_content(path.read_text(), ["run_command"])
    assert "call:read_file" not in rendered
    assert "call:search_files" not in rendered
    if path.name == "systemprompt_subagent.txt":
        return
    assert "README.md" in rendered
    assert "Read it first" in rendered
    if "interactive" in path.name:
        # A session's line about tools/ has always followed read_file alone.
        assert "notes/" in rendered
    else:
        assert "Read tools/" in rendered
        assert "write what must not be lost to a file" in rendered


@pytest.mark.parametrize("profile", BASELINE["tools"])
@pytest.mark.parametrize("path", SOURCES, ids=lambda p: p.name)
def test_full_tool_render_is_byte_identical(path, profile):
    rendered = render_instruction_content(path.read_text(), BASELINE["tools"][profile])
    assert (
        hashlib.sha256(rendered.encode()).hexdigest()
        == BASELINE["sha256"][profile][path.name]
    )


def test_full_tool_baseline_covers_every_scaffold_and_condition():
    assert set(BASELINE["sha256"]["full"]) == {p.name for p in SOURCES}
    referenced = {
        name
        for p in SOURCES
        for name in re.findall(r'has_tool\("([^\"]+)"\)', p.read_text())
    }
    assert referenced <= set(BASELINE["tools"]["full"])
