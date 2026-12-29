"""Run the render step from each workflow with controlled kubeconform results."""

import os
from pathlib import Path
import subprocess

import pytest
import yaml


ROOT = Path(__file__).resolve().parents[1]
DOWNLOAD = "stdin - Job seed failed validation: failed downloading schema at https://example.test/job.json"
INVALID = "stdin - Job seed is invalid: problem validating schema"
OTHER = "stdin - Job seed failed validation: malformed input"


@pytest.mark.parametrize("workflow", ["develop", "main"])
@pytest.mark.parametrize(
    ("errors", "recover", "expected_calls", "success"),
    [
        ([], False, 1, True),
        ([DOWNLOAD, DOWNLOAD], True, 2, True),
        ([DOWNLOAD], False, 3, False),
        ([INVALID], False, 1, False),
        ([OTHER], False, 1, False),
        ([DOWNLOAD, INVALID], False, 1, False),
        ([DOWNLOAD, OTHER], False, 1, False),
    ],
)
def test_chart_validation(tmp_path, workflow, errors, recover, expected_calls, success):
    jobs = yaml.safe_load((ROOT / f".github/workflows/{workflow}.yml").read_text())[
        "jobs"
    ]
    step = next(
        s
        for s in jobs["chart-test"]["steps"]
        if s.get("name", "").startswith("Render + kubeconform")
    )
    command = step["run"].replace("${{ matrix.scenario }}", "single-origin-local")

    def stub(name, script):
        path = tmp_path / name
        path.write_text("#!/usr/bin/env bash\nset -eu\n" + script)
        path.chmod(0o755)

    stub("helm", 'echo "$*" >> "$TEST_DIR/render"\necho "kind: Job"\n')
    stub("sleep", 'echo "$1" >> "$TEST_DIR/delays"\n')
    stub(
        "kubeconform",
        """
cat >> "$TEST_DIR/inputs"
if [[ -s "$TEST_DIR/report" ]]; then
  cat "$TEST_DIR/report"
  if [[ "$RECOVER" == yes ]]; then : > "$TEST_DIR/report"; fi
  exit 1
fi
echo 'Summary: 1 resource found parsing stdin - Valid: 1, Invalid: 0, Errors: 0, Skipped: 0'
""",
    )
    invalid = errors.count(INVALID)
    report = ""
    if errors:
        report = "\n".join(errors) + (
            f"\nSummary: {len(errors)} resources found parsing stdin - Valid: 0, "
            f"Invalid: {invalid}, Errors: {len(errors) - invalid}, Skipped: 0\n"
        )
    (tmp_path / "report").write_text(report)
    result = subprocess.run(
        ["bash", "-eo", "pipefail", "-c", command],
        cwd=ROOT,
        env={
            **os.environ,
            "PATH": f"{tmp_path}:{os.environ['PATH']}",
            "TEST_DIR": str(tmp_path),
            "RECOVER": "yes" if recover else "no",
        },
        text=True,
        capture_output=True,
    )
    assert (result.returncode == 0) == success, result.stdout + result.stderr
    assert (tmp_path / "render").read_text().splitlines() == [
        "template srw helm/ -f helm/ci/single-origin-local-values.yaml"
    ]
    assert (tmp_path / "inputs").read_text().splitlines() == [
        "kind: Job"
    ] * expected_calls
    assert report in result.stdout + result.stderr
    if expected_calls > 1:
        assert (tmp_path / "delays").read_text().splitlines() == ["10", "20"][
            : expected_calls - 1
        ]
