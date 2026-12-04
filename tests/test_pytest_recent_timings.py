"""Per-run scheduling weights: recent measured durations over the committed ones.

The weights only decide balance; what must never happen is a crash or a
partial file, because every shard partitions with the one file this writes.
"""

from __future__ import annotations

import json
from pathlib import Path
import subprocess

from scripts.pytest_recent_timings import main, merge, recent_measurements


def test_newest_samples_decide_and_unmeasured_files_keep_the_committed_weight():
    base = {"tests/test_old.py": 9.0, "tests/test_kept.py": 4.0}
    newest_first = [
        {"tests/test_old.py": 30.0},
        {"tests/test_old.py": 10.0, "tests/test_new.py": 2.0},
        {"tests/test_old.py": 20.0},
    ]
    assert merge(base, newest_first) == {
        "tests/test_kept.py": 4.0,
        "tests/test_new.py": 2.0,
        "tests/test_old.py": 20.0,  # median of 30, 10, 20
    }


def test_only_the_newest_samples_count():
    newest_first = [{"t.py": 1.0}, {"t.py": 1.0}, {"t.py": 1.0}, {"t.py": 900.0}]
    assert merge({}, newest_first, samples=3) == {"t.py": 1.0}


def test_unusable_values_are_ignored():
    measured = [{"a.py": "nan", "b.py": -1, "c.py": "x", "d.py": None, "e.py": 3}]
    assert merge({"a.py": 5.0}, measured) == {"a.py": 5.0, "e.py": 3.0}


class FakeGh:
    """``gh run list`` / ``gh run download`` over canned runs and artifacts."""

    def __init__(self, runs: dict[int, tuple[str, dict[str, dict]]]):
        # run id -> (createdAt, {artifact name: file-timings.json content})
        self.runs = runs
        self.downloads: list[int] = []

    def __call__(self, cmd, **kwargs):
        if cmd[:3] == ["gh", "run", "list"]:
            listed = [
                {"databaseId": run_id, "createdAt": created}
                for run_id, (created, _) in self.runs.items()
            ]
            return subprocess.CompletedProcess(cmd, 0, json.dumps(listed), "")
        if cmd[:3] == ["gh", "run", "download"]:
            run_id = int(cmd[3])
            self.downloads.append(run_id)
            target = Path(cmd[cmd.index("--dir") + 1])
            artifacts = self.runs[run_id][1]
            if not artifacts:
                return subprocess.CompletedProcess(cmd, 1, "", "no artifact matches")
            for name, content in artifacts.items():
                (target / name).mkdir()
                (target / name / "file-timings.json").write_text(json.dumps(content))
            return subprocess.CompletedProcess(cmd, 0, "", "")
        raise AssertionError(cmd)


def test_runs_come_newest_first_and_a_rerun_before_the_attempt_it_replaced():
    gh = FakeGh(
        {
            1: ("2026-12-01T10:00:00Z", {"python-file-timings-0-1": {"a.py": 1.0}}),
            3: (
                "2026-12-03T10:00:00Z",
                {
                    "python-file-timings-0-1": {"a.py": 3.1},
                    "python-file-timings-0-2": {"a.py": 3.2},
                },
            ),
            2: ("2026-12-02T10:00:00Z", {}),  # docs push: no Python shards
        }
    )
    measurements, used = recent_measurements("o/r", "develop.yml", "develop", 5, 20, gh)
    assert used == [3, 1]
    assert measurements == [{"a.py": 3.2}, {"a.py": 3.1}, {"a.py": 1.0}]


def test_stops_after_enough_runs_with_durations():
    gh = FakeGh(
        {
            run_id: (f"2026-12-0{run_id}T10:00:00Z", {"python-file-timings-0-1": {}})
            for run_id in range(1, 6)
        }
    )
    _, used = recent_measurements("o/r", "develop.yml", "develop", 2, 20, gh)
    assert used == [5, 4]
    assert gh.downloads == [5, 4]


def test_any_failure_writes_the_committed_weights(tmp_path):
    base = tmp_path / "base.json"
    base.write_text(json.dumps({"tests/test_a.py": 2.5}))
    out = tmp_path / "weights" / "pytest_file_timings.json"

    def broken(cmd, **kwargs):
        raise FileNotFoundError("gh")

    assert (
        main(["--repo", "o/r", "--base", str(base), "--output", str(out)], broken) == 0
    )
    assert json.loads(out.read_text()) == {"tests/test_a.py": 2.5}


def test_writes_the_merged_weights(tmp_path):
    base = tmp_path / "base.json"
    base.write_text(json.dumps({"tests/test_a.py": 2.5, "tests/test_b.py": 1.0}))
    out = tmp_path / "w.json"
    gh = FakeGh(
        {
            7: (
                "2026-12-03T10:00:00Z",
                {"python-file-timings-1-1": {"tests/test_b.py": 8}},
            )
        }
    )
    main(["--repo", "o/r", "--base", str(base), "--output", str(out)], gh)
    assert json.loads(out.read_text()) == {
        "tests/test_a.py": 2.5,
        "tests/test_b.py": 8.0,
    }
