"""The voice gateway's CI job runs what only it can run; browser_live_talk.md §12.2.

The combined suite has no Pipecat and skips the files that need it, so a file
missing from the ``test-voice-gateway`` job would run nowhere and nobody
would see it.
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

import pytest
import yaml

from tests._voice_venv import need_pipecat

ROOT = Path(__file__).resolve().parents[1]
FILES = sorted(p for p in (ROOT / "tests").glob("test_voice_gateway_*.py"))
#: What only the voice job's environment has: the helper that asks for it, or
#: an import that would fail without it.
NEEDS = re.compile(
    r"^\s*need_pipecat\(\)$"
    r"|^\s*(?:from|import) pipecat\b"
    r"|^from voice_gateway\.engines\.cascade\.(?:engine|services|transport|turns)\b",
    re.MULTILINE,
)
#: Skips itself in a job whose task it is.
SKIPS = re.compile(r"importorskip\(\s*[\"']pipecat")
#: The cases every way into the gateway must pass, in the gateway's own locked
#: versions of aiohttp and Python.
OWN = {
    "tests/test_voice_gateway_channels.py",
    "tests/test_voice_gateway_audio_socket.py",
    "tests/test_voice_gateway_places.py",
    "tests/test_voice_gateway_meeting.py",
    "tests/test_voice_gateway_push.py",
    "tests/test_voice_gateway_tryouts.py",
}


def job(name: str) -> tuple[str, dict]:
    text = (ROOT / ".github" / "workflows" / f"{name}.yml").read_text()
    return text, yaml.safe_load(text)["jobs"]["test-voice-gateway"]


def test_step(name: str) -> dict:
    (step,) = [
        step for step in job(name)[1]["steps"] if "-m pytest" in step.get("run", "")
    ]
    return step


test_step.__test__ = False


def listed(name: str) -> set[str]:
    return set(re.findall(r"tests/\S+\.py", test_step(name)["run"]))


@pytest.mark.parametrize("name", ["develop", "main"])
def test_every_file_that_needs_pipecat_is_in_the_voice_job(name):
    here = Path(__file__).name
    needing = {
        f"tests/{path.name}"
        for path in FILES
        if path.name != here and NEEDS.search(path.read_text())
    }
    assert "tests/test_voice_gateway_cascade.py" in needing
    assert needing | OWN <= listed(name)
    assert all((ROOT / path).is_file() for path in listed(name))


def test_both_pipelines_run_the_same_files():
    assert listed("develop") == listed("main")


@pytest.mark.parametrize("name", ["develop", "main"])
def test_every_part_of_the_voice_job_runs_and_no_file_runs_twice(name):
    run = test_step(name)["run"]
    parts = [int(part) for part in re.findall(r"^\s*(\d+)\) files=", run, re.M)]
    assert parts == job(name)[1]["strategy"]["matrix"]["part"]
    files = re.findall(r"tests/\S+\.py", run)
    assert len(files) == len(set(files))


@pytest.mark.parametrize("name", ["develop", "main"])
def test_the_voice_job_fails_without_pipecat_and_pins_its_tools(name):
    _, voice = job(name)
    assert test_step(name)["env"]["SRW_REQUIRE_PIPECAT"] == "1"
    (install,) = [
        line
        for step in voice["steps"]
        for line in step.get("run", "").splitlines()
        if "pip install pytest" in line
    ]
    packages = install.split("pip install ")[1].split()
    assert {p.partition("==")[0] for p in packages} == {"pytest", "pytest-asyncio"}
    assert all(re.fullmatch(r"[a-z-]+==\d+\.\d+\.\d+", p) for p in packages)


def test_no_file_skips_itself_in_the_voice_job():
    here = Path(__file__).name
    assert [
        path.name
        for path in FILES
        if path.name != here and SKIPS.search(path.read_text())
    ] == []


def test_a_missing_pipecat_is_an_error_only_in_the_voice_job(monkeypatch):
    monkeypatch.setitem(sys.modules, "pipecat", None)
    monkeypatch.delenv("SRW_REQUIRE_PIPECAT", raising=False)
    with pytest.raises(pytest.skip.Exception):
        need_pipecat()
    monkeypatch.setenv("SRW_REQUIRE_PIPECAT", "1")
    with pytest.raises(ModuleNotFoundError):
        need_pipecat()


def test_what_the_voice_tests_read_starts_the_voice_job():
    """develop.yml runs the job for the paths named here."""
    text, _ = job("develop")
    (paths,) = re.findall(
        r"git diff --name-only \"\$BASE\" HEAD -- ((?:(?!git diff).)*?)\| grep -q \.; then"
        r"\s+echo \"voice=true\"",
        text,
        re.DOTALL,
    )
    named = set(re.findall(r"'([^']+)'", paths))
    assert {
        "src/voice_gateway/",
        "src/shared/live_voice/",
        "src/shared/runtime/live/",
        "tests/live_voice/",
        "docs/voice-gateway.md",
        "tests/test_voice_gateway_*",
    } <= named
    helpers = {
        f"tests/{module}.py"
        for path in FILES
        for module in re.findall(r"^from tests\.(_\w+) import", path.read_text(), re.M)
    }
    assert "tests/_fake_asterisk.py" in helpers and helpers <= named


def test_the_image_has_every_shared_module_the_gateway_imports():
    """The gateway's image has no installed project: what is not copied is a
    crash at start. A change of such a module must also build the image."""
    imported = set()
    for path in (ROOT / "src/voice_gateway").rglob("*.py"):
        imported |= set(
            re.findall(r"^\s*(?:from|import) shared\.(\w+)", path.read_text(), re.M)
        )
    assert imported == {"live_voice"}
    dockerfile = (ROOT / "docker/Dockerfile.voice-gateway").read_text()
    copied = set(re.findall(r"^COPY src/(shared/\S+) /app/\1$", dockerfile, re.M))
    assert copied == {"shared/__init__.py", "shared/live_voice/"}
    (paths,) = re.findall(r"VOICE_GATEWAY_PATHS=\(([^)]*)\)", job("develop")[0])
    assert {f"src/{path}" for path in copied} <= set(paths.split())
