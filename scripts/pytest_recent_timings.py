#!/usr/bin/env python3
"""Scheduling weights for one CI run: the committed weights, updated with the
file durations that recent develop runs measured.

Runs once per workflow run, in the ``pytest-weights`` job, and every Python
shard downloads the one file it writes. The shards must partition with the same
weights, or a file runs in two shards or in none, so no shard computes them for
itself.

Why at run time: ``policy/pytest_file_timings.json`` went unrefreshed from
2026-09-30 to 2026-12-03 while the suite grew from 40k to 64k tests, and the two
shards drifted to 83 vs 108 summed minutes. CI cannot commit a refresh (the
develop ruleset refuses bot pushes), so each run refreshes its own copy from the
``python-file-timings-<shard>-<attempt>`` artifacts that develop's shards upload.

Per file, the median of its newest :data:`SAMPLES` measurements wins, which
irons out runner speed: one shard's files took 114 summed minutes on one runner
and 70 on the rerun. A file no recent run measured keeps its committed weight.

Fails open: without ``gh`` or a token, on an API error or an unreadable
artifact, it writes the committed weights unchanged. That costs balance, never
coverage.
"""

from __future__ import annotations

import argparse
from collections.abc import Callable, Iterable
import json
import math
from pathlib import Path
import statistics
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]

#: The artifacts develop's shards upload: ``python-file-timings-<shard>-<attempt>``.
ARTIFACT_PREFIX = "python-file-timings-"

#: Measurements per file that go into its median.
SAMPLES = 5

Runner = Callable[..., subprocess.CompletedProcess]


def _durations(data: object) -> dict[str, float]:
    """The usable ``path -> seconds`` entries of one timings file."""
    if not isinstance(data, dict):
        return {}
    out: dict[str, float] = {}
    for path, seconds in data.items():
        try:
            value = float(seconds)
        except (TypeError, ValueError):
            continue
        if isinstance(path, str) and math.isfinite(value) and value >= 0:
            out[path] = value
    return out


def merge(
    base: dict[str, float],
    measurements: Iterable[dict[str, float]],
    samples: int = SAMPLES,
) -> dict[str, float]:
    """``base`` with each measured file set to the median of its newest samples.

    ``measurements`` must come newest first.
    """
    newest: dict[str, list[float]] = {}
    for measurement in measurements:
        for path, seconds in _durations(measurement).items():
            values = newest.setdefault(path, [])
            if len(values) < samples:
                values.append(seconds)
    weights = dict(_durations(base))
    for path, values in newest.items():
        weights[path] = round(statistics.median(values), 3)
    return dict(sorted(weights.items()))


def _attempt(artifact: str) -> int:
    try:
        return int(artifact.rsplit("-", 1)[1])
    except (IndexError, ValueError):
        return 0


def recent_measurements(
    repo: str,
    workflow: str,
    branch: str,
    runs: int,
    scan: int,
    run: Runner = subprocess.run,
) -> tuple[list[dict[str, float]], list[int]]:
    """File durations of the newest ``runs`` runs that uploaded any, newest first.

    Looks at no more than the newest ``scan`` completed runs. Returns the
    measurements and the ids of the runs they came from.
    """
    listed = run(
        [
            "gh", "run", "list", "--repo", repo, "--workflow", workflow,
            "--branch", branch, "--status", "completed", "--limit", str(scan),
            "--json", "databaseId,createdAt",
        ],
        capture_output=True, text=True, check=True,
    )  # fmt: skip
    candidates = sorted(
        json.loads(listed.stdout), key=lambda r: r["createdAt"], reverse=True
    )
    measurements: list[dict[str, float]] = []
    used: list[int] = []
    for candidate in candidates:
        if len(used) >= runs:
            break
        run_id = int(candidate["databaseId"])
        with tempfile.TemporaryDirectory() as tmp:
            downloaded = run(
                [
                    "gh", "run", "download", str(run_id), "--repo", repo,
                    "--pattern", f"{ARTIFACT_PREFIX}*", "--dir", tmp,
                ],
                capture_output=True, text=True,
            )  # fmt: skip
            if downloaded.returncode != 0:
                # Typically "no artifact matches": a run without Python shards.
                continue
            found = [
                (_attempt(path.parent.name), json.loads(path.read_text()))
                for path in Path(tmp).glob(f"{ARTIFACT_PREFIX}*/file-timings.json")
            ]
        if not found:
            continue
        # A rerun is newer than the attempt it replaced.
        found.sort(key=lambda item: item[0], reverse=True)
        measurements.extend(_durations(data) for _, data in found)
        used.append(run_id)
    return measurements, used


def _read_weights(path: Path) -> dict[str, float]:
    try:
        return _durations(json.loads(path.read_text()))
    except (OSError, ValueError):
        return {}


def main(argv: list[str] | None = None, run: Runner = subprocess.run) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--repo", required=True, help="OWNER/NAME")
    parser.add_argument("--workflow", default="develop.yml")
    parser.add_argument("--branch", default="develop")
    parser.add_argument(
        "--base", type=Path, default=ROOT / "policy/pytest_file_timings.json"
    )
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument(
        "--runs", type=int, default=5, help="runs with durations to use"
    )
    parser.add_argument("--scan", type=int, default=20, help="newest runs to look at")
    args = parser.parse_args(argv)

    base = _read_weights(args.base)
    try:
        measurements, used = recent_measurements(
            args.repo, args.workflow, args.branch, args.runs, args.scan, run
        )
    except (
        OSError,
        subprocess.SubprocessError,
        ValueError,
        KeyError,
        TypeError,
    ) as exc:
        # Fail open: the committed weights only cost balance.
        print(
            f"::warning::pytest weights: recent durations unavailable ({exc}); "
            "using the committed weights"
        )
        measurements, used = [], []

    weights = merge(base, measurements)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(weights, indent=2) + "\n")
    measured = {path for m in measurements for path in m}
    print(
        f"pytest weights: {len(weights)} files, {len(measured)} from runs "
        f"{', '.join(map(str, used)) or 'none'}, the rest committed"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
