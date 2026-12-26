"""Parallel verification remains a prerequisite for every existing publisher."""

from pathlib import Path
import subprocess
import os

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize("branch", ["main", "develop"])
def test_parallel_jobs_preserve_publication_gates(branch):
    jobs = yaml.safe_load((ROOT / f".github/workflows/{branch}.yml").read_text())[
        "jobs"
    ]
    python = jobs["test-python-shards"]
    assert python["strategy"] == {
        "fail-fast": False,
        "matrix": {"shard": [0, 1, 2, 3, 4, 5]},
    }
    run = next(s["run"] for s in python["steps"] if s.get("name") == "Run tests")
    assert "scripts/pytest_shard.py" in run
    # The shard count must equal the matrix, or files fall between shards.
    assert "--index ${{ matrix.shard }} --count 6" in run
    assert "test-python-shards" in jobs["test-python"]["needs"]
    assert "always()" in jobs["test-python"]["if"]
    gate = jobs["test-cockpit"]
    assert {"test-cockpit-build", "test-cockpit-unit", "test-cockpit-browser"} <= set(
        gate["needs"]
    )
    assert "always()" in gate["if"]
    browser = jobs["test-cockpit-browser"]
    assert browser["strategy"]["fail-fast"] is False
    assert browser["strategy"]["matrix"]["gate"] == [
        "canvas",
        "cloud-review",
        "legion",
        "job-result",
        "live-talk",
    ]
    assert browser["needs"] == ["test-cockpit-build"]
    upload = next(
        s["with"]
        for s in jobs["test-cockpit-build"]["steps"]
        if s.get("uses", "").startswith("actions/upload-artifact@")
    )
    download = next(
        s["with"]
        for s in browser["steps"]
        if s.get("uses", "").startswith("actions/download-artifact@")
    )
    # Rerun failed browser jobs must find the earlier successful build; rerun
    # all jobs must replace it without an immutable-artifact name collision.
    assert upload["name"] == download["name"] == "cockpit-production"
    assert upload["overwrite"] is True
    for name, job in jobs.items():
        if name.startswith("build-"):
            assert {"test-python", "test-cockpit"} <= set(job["needs"]), name


@pytest.mark.parametrize(
    "failed", ["UNIT_RESULT", "BUILD_RESULT", "BROWSER_RESULT", None]
)
@pytest.mark.parametrize("outcome", ["failure", "cancelled", "skipped"])
def test_aggregate_gate_shell_rejects_every_non_success(failed, outcome):
    jobs = yaml.safe_load((ROOT / ".github/workflows/main.yml").read_text())["jobs"]
    script = jobs["test-cockpit"]["steps"][0]["run"]
    env = dict(
        os.environ,
        UNIT_RESULT="success",
        BUILD_RESULT="success",
        BROWSER_RESULT="success",
    )
    if failed:
        env[failed] = outcome
    result = subprocess.run(["bash", "-e", "-c", script], env=env)
    assert (result.returncode == 0) is (failed is None)


def test_stage1_reuse_skips_heavy_work_and_passes_verified_digest_to_stage2():
    jobs = yaml.safe_load((ROOT / ".github/workflows/main.yml").read_text())["jobs"]
    base = jobs["build-agent-vm-base-stage1"]
    assert base["outputs"]["image"] == "${{ steps.resolved.outputs.image }}"
    for step in base["steps"]:
        if step.get("name", "").startswith(
            ("Packer", "Free disk", "Install QEMU", "Build and push", "Download Ubuntu")
        ):
            assert "steps.base.outputs.reuse != 'true'" in step["if"]
    pull = next(
        s
        for s in jobs["build-agent-vm-base"]["steps"]
        if s.get("name") == "Pull stage1 containerDisk and extract qcow2"
    )
    assert (
        pull["env"]["VERIFIED_STAGE1_IMAGE"]
        == "${{ needs.build-agent-vm-base-stage1.outputs.image }}"
    )
    assert 'test "${{ github.event_name }}" = pull_request' in pull["run"]


def test_all_stage1_writers_record_the_same_input_identity():
    for workflow in ("main.yml", "develop.yml", "stage1-rebuild.yml"):
        text = (ROOT / ".github/workflows" / workflow).read_text()
        assert "python3 ../../scripts/vm_stage1_image.py" in text
        assert '--build-arg "SRW_STAGE1_INPUTS=${STAGE1_INPUTS}"' in text


@pytest.mark.parametrize("branch", ["main", "develop"])
def test_every_shard_partitions_with_the_one_weights_file_of_its_run(branch):
    """Shards that weigh files differently partition differently: a test file
    then runs in two shards or in none, and every shard still passes."""
    jobs = yaml.safe_load((ROOT / f".github/workflows/{branch}.yml").read_text())[
        "jobs"
    ]
    weights = jobs["pytest-weights"]
    assert weights["permissions"] == {"contents": "read", "actions": "read"}
    merge = next(
        s for s in weights["steps"] if "pytest_recent_timings.py" in s.get("run", "")
    )
    assert "--output pytest-weights/pytest_file_timings.json" in merge["run"]
    upload = next(
        s["with"]
        for s in weights["steps"]
        if s.get("uses", "").startswith("actions/upload-artifact@")
    )
    # One stable name: a rerun of failed shards must find this run's file.
    assert upload["name"] == "pytest-weights"
    assert upload["overwrite"] is True
    assert upload["if-no-files-found"] == "error"

    python = jobs["test-python-shards"]
    assert "pytest-weights" in python["needs"]
    # No always(): a missing weights file skips the shards, and test-python
    # turns red instead of shards partitioning without it.
    assert "always()" not in python.get("if", "")
    download = next(
        s["with"]
        for s in python["steps"]
        if s.get("uses", "").startswith("actions/download-artifact@")
    )
    assert download == {"name": "pytest-weights", "path": "pytest-weights"}
    run = next(s["run"] for s in python["steps"] if s.get("name") == "Run tests")
    assert "--timings pytest-weights/pytest_file_timings.json" in run


def test_develop_shards_upload_the_durations_the_next_runs_weigh_with():
    jobs = yaml.safe_load((ROOT / ".github/workflows/develop.yml").read_text())["jobs"]
    uploads = [
        s["with"]
        for s in jobs["test-python-shards"]["steps"]
        if s.get("uses", "").startswith("actions/upload-artifact@")
    ]
    small = next(u for u in uploads if u["name"].startswith("python-file-timings-"))
    # scripts/pytest_recent_timings.py parses the attempt from this name.
    assert small["name"] == (
        "python-file-timings-${{ matrix.shard }}-${{ github.run_attempt }}"
    )
    assert small["path"].endswith("/file-timings.json")
