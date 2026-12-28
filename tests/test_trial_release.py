"""Run the release handoff with disposable Docker, smoke and compression stubs."""

import os
from pathlib import Path
import subprocess

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "scripts/release/trial.sh"
IMAGE = "ghcr.io/example/srw-trial:offline-v1.2.3"
DIGEST = "sha256:" + "a" * 64


@pytest.fixture
def run(tmp_path):
    def executable(name, commands):
        path = tmp_path / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("#!/usr/bin/env bash\nset -eu\n" + commands)
        path.chmod(0o755)

    executable(
        "docker",
        """\
echo "$1" >> calls
case "$1" in
    image)
        case "$4" in
            *Architecture*) echo linux/amd64 ;;
            *RepoDigests*) echo "ghcr.io/example/srw-trial@$DIGEST" ;;
            *) echo "${IMAGE_ID:-original}" ;;
        esac ;;
    run)
        case "$*" in
            *inventory.txt*) echo inventory ;;
            *) printf '%s' "${EMBEDDED:-chart}" ;;
        esac ;;
    save) printf archive ;;
    load) test "$(cat)" = archive ;;
    push) exit "${PUSH_STATUS:-0}" ;;
    buildx) echo "${REMOTE:-$DIGEST}" ;;
    --config) test -d "$2" && exit "${ANONYMOUS_STATUS:-0}" ;;
    *) exit 2 ;;
esac
""",
    )
    executable(
        "tests/e2e/trial/smoke.sh", 'echo "$*" > smoke\nexit "${SMOKE_STATUS:-0}"'
    )
    executable(
        "zstd",
        """\
case "$1" in
    -dc) cat "$2" ;;
    -q) cat > "${!#}" ;;
    *) exit 2 ;;
esac
""",
    )
    (tmp_path / "chart").write_text("chart")

    def invoke(operation, variant="offline", *, fails=False, **variables):
        result = subprocess.run(
            [SCRIPT, operation, variant, IMAGE, "chart", "handoff"],
            cwd=tmp_path,
            env={
                **os.environ,
                "PATH": f"{tmp_path}:{os.environ['PATH']}",
                "GITHUB_OUTPUT": "outputs",
                "GITHUB_STEP_SUMMARY": "summary",
                "DIGEST": DIGEST,
                **variables,
            },
            capture_output=True,
            text=True,
        )
        assert (result.returncode != 0) == fails, result
        return result

    return invoke


@pytest.mark.parametrize(
    "variant, suffix", [("connected", ""), ("offline", " --offline")]
)
def test_release_handoff_runs_the_correct_smoke_test_and_reports_the_verified_pin(
    run, tmp_path, variant, suffix
):
    for action in ("test", "export", "load", "push"):
        run(action, variant)
    assert (tmp_path / "smoke").read_text().strip() == IMAGE + suffix
    assert (tmp_path / "outputs").read_text().strip() == f"pin={IMAGE}@{DIGEST}"


def test_bad_embedded_chart_stops_before_privileged_start(run, tmp_path):
    run("test", fails=True, EMBEDDED="other")
    assert not (tmp_path / "smoke").exists()


def test_a_failed_smoke_test_invalidates_even_a_previous_success(run, tmp_path):
    run("test")
    run("test", fails=True, SMOKE_STATUS="1")
    run("export", fails=True)
    assert "save" not in (tmp_path / "calls").read_text()


def test_corrupt_archive_never_reaches_docker_load(run, tmp_path):
    run("test")
    run("export")
    (tmp_path / "handoff/image.tar.zst").write_bytes(b"damaged")
    run("load", fails=True)
    assert "load" not in (tmp_path / "calls").read_text()


def test_replaced_image_or_chart_stops_publication(run, tmp_path):
    run("test")
    run("export")
    run("load", fails=True, IMAGE_ID="changed")
    run("push", fails=True, IMAGE_ID="changed")
    (tmp_path / "chart").write_text("replacement")
    run("push", fails=True)
    assert "push" not in (tmp_path / "calls").read_text()


@pytest.mark.parametrize(
    "error",
    [{"PUSH_STATUS": "1"}, {"REMOTE": "sha256:" + "b" * 64}, {"REMOTE": "missing"}],
)
def test_push_failure_or_unexpected_registry_digest_has_no_release_output(
    run, tmp_path, error
):
    run("test")
    run("push", fails=True, **error)
    assert not (tmp_path / "outputs").exists()


def test_private_first_push_warns_without_changing_visibility(run, tmp_path):
    run("test")
    result = run("push", ANONYMOUS_STATUS="1")
    assert "::warning::Anonymous access" in result.stdout
    assert (tmp_path / "outputs").read_text().strip() == f"pin={IMAGE}@{DIGEST}"
