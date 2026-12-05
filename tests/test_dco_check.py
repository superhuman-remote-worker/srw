"""scripts/check_dco.py: a contribution's commits each carry a sign-off line.

The pull-request job in .github/workflows/ci-policy.yml runs the script over
what a fork's pull request adds. These tests drive it against a throwaway
repository.
"""

from __future__ import annotations

import importlib.util
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts/check_dco.py"

spec = importlib.util.spec_from_file_location("check_dco", SCRIPT)
check_dco = importlib.util.module_from_spec(spec)
spec.loader.exec_module(check_dco)


def git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ["git", *args],
        cwd=repo,
        check=True,
        capture_output=True,
        text=True,
        env={
            "PATH": "/usr/bin:/bin",
            "HOME": str(repo),
            "GIT_CONFIG_NOSYSTEM": "1",
            "GIT_AUTHOR_NAME": "Ada Example",
            "GIT_AUTHOR_EMAIL": "ada@example.com",
            "GIT_COMMITTER_NAME": "Ada Example",
            "GIT_COMMITTER_EMAIL": "ada@example.com",
        },
    ).stdout.strip()


def commit(repo: Path, name: str, message: str, *flags: str) -> str:
    (repo / name).write_text(name)
    git(repo, "add", name)
    git(repo, "commit", "-q", "-m", message, *flags)
    return git(repo, "rev-parse", "HEAD")


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    git(tmp_path, "init", "-q", "-b", "main")
    commit(tmp_path, "base", "base commit, older than the contribution")
    git(tmp_path, "checkout", "-q", "-b", "work")
    return tmp_path


def run(
    repo: Path, base: str = "main", head: str = "work"
) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, str(SCRIPT), base, head],
        cwd=repo,
        capture_output=True,
        text=True,
    )


def test_signed_commits_pass(repo):
    commit(repo, "a", "first change", "-s")
    commit(repo, "b", "second change", "-s")
    result = run(repo)
    assert result.returncode == 0, result.stdout
    assert check_dco.unsigned_commits("main", "work", cwd=str(repo)) == []


def test_an_unsigned_commit_fails_and_is_named(repo):
    commit(repo, "a", "signed change", "-s")
    unsigned = commit(repo, "b", "change without the line")
    result = run(repo)
    assert result.returncode == 1
    assert unsigned[:12] in result.stdout
    assert "change without the line" in result.stdout
    assert "signed change" not in result.stdout
    assert "git rebase --signoff main" in result.stdout


def test_commits_older_than_the_base_are_not_asked(repo):
    # The base commit has no sign-off; only what the contribution adds counts.
    commit(repo, "a", "the contribution", "-s")
    assert run(repo).returncode == 0


def test_a_line_that_is_not_a_trailer_or_has_no_address_does_not_count(repo):
    commit(
        repo, "a", "mentions it\n\nSigned-off-by: appears in the middle\n\nof the body"
    )
    commit(repo, "b", "no address\n\nSigned-off-by: Ada Example")
    assert len(check_dco.unsigned_commits("main", "work", cwd=str(repo))) == 2


def test_a_merge_commit_is_skipped(repo):
    commit(repo, "a", "the contribution", "-s")
    git(repo, "checkout", "-q", "main")
    commit(repo, "c", "the base moved on")
    git(repo, "checkout", "-q", "work")
    git(repo, "merge", "-q", "--no-ff", "-m", "merge main into work", "main")
    # main..work holds the signed commit and the unsigned merge, nothing else.
    assert run(repo).returncode == 0


def test_an_empty_range_passes(repo):
    assert run(repo).returncode == 0


def test_a_range_git_cannot_list_is_an_error_not_a_pass(repo):
    assert run(repo, base="no-such-branch").returncode == 2


def test_the_pull_request_job_covers_forks_only_and_what_they_add():
    workflow = yaml.safe_load((ROOT / ".github/workflows/ci-policy.yml").read_text())
    job = workflow["jobs"]["dco"]
    assert job["runs-on"] == "ubuntu-latest"
    assert (
        "github.event.pull_request.head.repo.full_name != github.repository"
        in job["if"]
    )
    checkout, check = job["steps"]
    assert checkout["with"]["fetch-depth"] == 0
    assert check["run"] == "python3 scripts/check_dco.py 'HEAD^1' 'HEAD^2'"
