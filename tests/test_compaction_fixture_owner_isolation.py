"""Actual compaction tests must arrange and restore their own lifecycle owners."""

import os
import subprocess
import sys
from pathlib import Path

import pytest


@pytest.mark.parametrize(
    "name",
    [
        "test_compact_refuses_while_rewind_lock_held",
        "test_compact_boundary_maps_to_keep_recent",
        "test_compact_boundary_excludes_injections_from_keep_count",
    ],
)
@pytest.mark.parametrize(
    "state", ["open", "termination", "retirement", "pending-task", "sentinel"]
)
def test_legacy_compaction_fixture_isolates_and_restores_prior_life(name, state):
    env = {**os.environ, "KUBECONFIG": "/dev/null"}
    # This child loads a repository-only pytest plugin before collection adds
    # the test root. Keep that test import available under CI's safe-path env.
    for key in (
        "PYTHONPATH",
        "PYTHONSAFEPATH",
        "PYTEST_ADDOPTS",
        "PYTEST_PLUGINS",
        "PYTEST_XDIST_WORKER",
    ):
        env.pop(key, None)
    env["COMPACTION_INHERITED_STATE"] = state
    try:
        result = subprocess.run(
            [
                sys.executable,
                "-m",
                "pytest",
                "-p",
                "tests._compaction_lifecycle_inherited_state_plugin",
                "tests/test_rewind_handler.py::" + name,
                # Prints the test's name when it starts, so that a timeout's
                # output tells a wait inside the test from a slow start.
                "-v",
                "--tb=short",
                "--maxfail=0",
                "-p",
                "no:cacheprovider",
            ],
            cwd=Path(__file__).resolve().parents[1],
            env=env,
            capture_output=True,
            # The whole child pytest, imports included: over 10 s on a loaded
            # CI runner. Only a real wait may reach the limit.
            timeout=60,
        )
    except subprocess.TimeoutExpired as exc:
        output = (exc.stdout or b"") + (exc.stderr or b"")
        pytest.fail(
            "compaction fixture waited behind another file's life; the child's "
            "output:\n" + output.decode(errors="replace")
        )
    assert result.returncode == 0, (result.stdout + result.stderr).decode(
        errors="replace"
    )
