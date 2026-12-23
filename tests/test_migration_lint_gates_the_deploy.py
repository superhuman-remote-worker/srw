"""The develop deploy waits for the migration lint, and the lint misses nothing.

A migration is applied as soon as the new orchestrator starts, and the runner's
checksum guard then forbids changing the file. A lint verdict that arrives after
the deploy is therefore too late: the only thing left is to exclude the file.
"""

import os
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = "scripts/lint-changed-migrations.sh"
APP = "src/orchestrator/database/migrations/app"


def _jobs(name: str) -> dict:
    return yaml.safe_load((ROOT / ".github/workflows" / name).read_text())["jobs"]


def test_the_deploy_needs_a_green_migration_lint():
    jobs = _jobs("develop.yml")
    deploy = jobs["deploy-experimental"]
    assert "migration-lint" in deploy["needs"]
    # `always()` runs the job whatever its needs did, so the condition itself has
    # to name the result; "not failure" would let a skipped lint through.
    assert "needs.migration-lint.result == 'success'" in deploy["if"]
    assert "if" not in jobs["migration-lint"]


def test_the_deploy_gate_lints_everything_main_does_not_have():
    step = _jobs("develop.yml")["migration-lint"]["steps"][-1]["run"]
    assert "git fetch --no-tags origin main" in step
    assert "git merge-base FETCH_HEAD" in step
    assert SCRIPT in step
    assert "github.event.before" not in step


def test_both_workflows_use_the_one_script():
    run = "\n".join(
        step.get("run", "") for step in _jobs("db-migrations.yml")["squawk"]["steps"]
    )
    assert SCRIPT in run
    assert "releases/download" not in run


@pytest.fixture
def repo(tmp_path):
    """A repository with one old migration, and a squawk that lists its files."""

    def git(*args):
        return subprocess.run(
            ["git", *args],
            cwd=tmp_path,
            check=True,
            capture_output=True,
            text=True,
            env={
                **os.environ,
                "GIT_CONFIG_GLOBAL": "/dev/null",
                "GIT_AUTHOR_NAME": "t",
                "GIT_AUTHOR_EMAIL": "t@example.invalid",
                "GIT_COMMITTER_NAME": "t",
                "GIT_COMMITTER_EMAIL": "t@example.invalid",
            },
        ).stdout.strip()

    (tmp_path / APP).mkdir(parents=True)
    (tmp_path / "scripts").mkdir()
    shutil.copy(ROOT / SCRIPT, tmp_path / SCRIPT)
    (tmp_path / ".squawk.toml").write_text(
        f'excluded_paths = ["{APP}/0003_frozen.sql"]\n'
    )
    squawk = tmp_path / "squawk"
    squawk.write_text('#!/bin/sh\nprintf "SQUAWK %s\\n" "$@"\nexit "${SQUAWK_RC:-0}"\n')
    squawk.chmod(0o755)
    (tmp_path / APP / "0002_old.sql").write_text("SELECT 2;\n")
    git("init", "-q", "-b", "main")
    git("add", ".")
    git("commit", "-qm", "base")

    def commit(name=None, text="SELECT 1;\n"):
        if name:
            (tmp_path / APP / name).write_text(text)
        else:
            (tmp_path / "README").write_text(git("rev-parse", "HEAD"))
        git("add", ".")
        git("commit", "-qm", name or "unrelated")
        return git("rev-parse", "HEAD")

    def lint(base, head="HEAD", rc=0):
        return subprocess.run(
            ["bash", SCRIPT, base, head],
            cwd=tmp_path,
            capture_output=True,
            text=True,
            env={**os.environ, "SQUAWK_BIN": str(squawk), "SQUAWK_RC": str(rc)},
        )

    return git, commit, lint


def test_a_refused_migration_stays_refused_after_the_next_push(repo):
    git, commit, lint = repo
    released = git("rev-parse", "HEAD")
    commit("0010_new.sql")
    commit()  # the next push does not touch the migration
    result = lint(released, rc=1)
    assert result.returncode != 0
    assert f"SQUAWK {APP}/0010_new.sql" in result.stdout
    assert "0002_old.sql" not in result.stdout


def test_nothing_new_and_only_excluded_files_pass(repo):
    git, commit, lint = repo
    released = git("rev-parse", "HEAD")
    commit()
    assert lint(released, rc=1).returncode == 0
    commit("0003_frozen.sql")
    result = lint(released, rc=1)
    assert result.returncode == 0
    assert "SQUAWK" not in result.stdout


def test_an_unknown_base_fails_instead_of_passing(repo):
    _, commit, lint = repo
    commit("0010_new.sql")
    assert lint("0" * 39 + "1").returncode != 0
