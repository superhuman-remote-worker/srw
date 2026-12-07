"""develop.yml skips a push that main.yml's pull_request run already checks.

While a pull request from develop into main is open, a push to develop starts
main.yml's pull_request run too. The ``release-pr`` job decides whether this
pipeline can skip; it may only say yes when it is sure main.yml runs.
"""

import os
import subprocess
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
JOBS = yaml.safe_load((ROOT / ".github/workflows/develop.yml").read_text())["jobs"]
GATE = "needs.release-pr.outputs.checked-by-main != 'true'"
SHA = "a" * 40
LATER = "b" * 40

FAKE_GH = r"""#!/usr/bin/env bash
echo "$*" >> "$FAKE_GH_LOG"
case "$1 $2" in
  "pr list")
    [ -n "${FAKE_LIST_FAIL:-}" ] && exit 1
    printf '%s\n' "${FAKE_PR:-}"
    ;;
  "pr view")
    calls=$(grep -c '^pr view' "$FAKE_GH_LOG")
    IFS=';' read -ra states <<< "$FAKE_VIEW"
    index=$(( calls <= ${#states[@]} ? calls - 1 : ${#states[@]} - 1 ))
    [ "${states[$index]}" = FAIL ] && exit 1
    printf '%s\n' "${states[$index]}"
    ;;
  "api repos/"*)
    printf '%s\n' "${FAKE_COMPARE:-behind}"
    ;;
  *)
    exit 1
    ;;
esac
"""


def _decide(tmp_path, event="push", ref="refs/heads/develop", **fake):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    (bin_dir / "gh").write_text(FAKE_GH)
    (bin_dir / "sleep").write_text("#!/bin/sh\n")
    for tool in ("gh", "sleep"):
        (bin_dir / tool).chmod(0o755)
    output = tmp_path / "output"
    log = tmp_path / "gh.log"
    log.touch()
    env = dict(
        os.environ,
        PATH=f"{bin_dir}:{os.environ['PATH']}",
        EVENT=event,
        REF=ref,
        SHA=SHA,
        GH_REPO="owner/repo",
        GITHUB_OUTPUT=str(output),
        GITHUB_STEP_SUMMARY=str(tmp_path / "summary"),
        FAKE_GH_LOG=str(log),
        **fake,
    )
    script = JOBS["release-pr"]["steps"][0]["run"]
    result = subprocess.run(
        ["bash", "-e", "-o", "pipefail", "-c", script],
        env=env,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
    lines = output.read_text().splitlines()
    assert len(lines) == 1, lines
    return lines[0], result.stdout, log.read_text()


@pytest.mark.parametrize(
    ("event", "ref"),
    [
        ("pull_request", "refs/pull/7/merge"),
        ("workflow_dispatch", "refs/heads/develop"),
        ("push", "refs/heads/feature"),
    ],
)
def test_only_a_push_to_develop_can_skip(tmp_path, event, ref):
    decision, _, calls = _decide(
        tmp_path, event=event, ref=ref, FAKE_PR="154", FAKE_VIEW=f"{SHA} MERGEABLE"
    )
    assert decision == "checked-by-main=false"
    assert calls == ""


def test_skips_when_the_open_pull_request_contains_the_push(tmp_path):
    decision, stdout, _ = _decide(tmp_path, FAKE_PR="154", FAKE_VIEW=f"{SHA} MERGEABLE")
    assert decision == "checked-by-main=true"
    assert "#154" in stdout


def test_waits_until_github_knows_whether_it_can_merge(tmp_path):
    decision, _, calls = _decide(
        tmp_path,
        FAKE_PR="154",
        FAKE_VIEW=f"{SHA} UNKNOWN;{SHA} UNKNOWN;{SHA} MERGEABLE",
    )
    assert decision == "checked-by-main=true"
    assert calls.count("pr view") == 3


def test_skips_when_a_later_push_already_moved_the_head(tmp_path):
    decision, _, calls = _decide(
        tmp_path, FAKE_PR="154", FAKE_VIEW=f"{LATER} MERGEABLE", FAKE_COMPARE="ahead"
    )
    assert decision == "checked-by-main=true"
    assert f"compare/{SHA}...{LATER}" in calls


@pytest.mark.parametrize(
    ("fake", "reason"),
    [
        ({"FAKE_PR": ""}, "no pull request"),
        ({"FAKE_LIST_FAIL": "1"}, "could not be read"),
        ({"FAKE_PR": "154", "FAKE_VIEW": f"{SHA} CONFLICTING"}, "merge conflict"),
        ({"FAKE_PR": "154", "FAKE_VIEW": f"{SHA} UNKNOWN"}, "within 2 minutes"),
        ({"FAKE_PR": "154", "FAKE_VIEW": "FAIL"}, "within 2 minutes"),
        (
            {
                "FAKE_PR": "154",
                "FAKE_VIEW": f"{LATER} MERGEABLE",
                "FAKE_COMPARE": "behind",
            },
            "within 2 minutes",
        ),
        (
            {
                "FAKE_PR": "154",
                "FAKE_VIEW": f"{LATER} MERGEABLE",
                "FAKE_COMPARE": "diverged",
            },
            "within 2 minutes",
        ),
    ],
)
def test_runs_unless_it_is_sure_main_checks_the_push(tmp_path, fake, reason):
    decision, stdout, _ = _decide(tmp_path, **fake)
    assert decision == "checked-by-main=false"
    assert reason in stdout


def test_gives_up_after_two_minutes(tmp_path):
    _, _, calls = _decide(tmp_path, FAKE_PR="154", FAKE_VIEW=f"{SHA} UNKNOWN")
    assert calls.count("pr view") == 24


def test_lists_only_pull_requests_from_this_repository(tmp_path):
    _, _, calls = _decide(tmp_path, FAKE_PR="")
    assert "--base main --head develop --state open" in calls
    assert "select(.isCrossRepository | not)" in calls


def test_every_job_waits_for_the_decision():
    for name, job in JOBS.items():
        if name == "release-pr":
            assert "needs" not in job
            continue
        needs = job.get("needs")
        assert needs, f"{name} would run before release-pr decides"
        if needs == "release-pr" or needs == ["release-pr"]:
            # A root job: it skips itself and so takes every job behind it.
            # !cancelled() lets it run when release-pr itself fails.
            assert GATE in job["if"], name
            assert "!cancelled()" in job["if"], name
