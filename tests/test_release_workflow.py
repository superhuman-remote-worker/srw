"""main.yml publishes only on a release run: a push to main or a dispatch on main.

resolve-version is the single gate. It runs only on a release run, and every
registry login, image push, :latest/:vX.Y.Z tag, chart push, git tag and
GitHub Release keys off its success. A PR to main, or a dispatch of this
workflow on any other ref, is a validation run that publishes nothing.
"""

from __future__ import annotations

from pathlib import Path
import re

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
RAW = (ROOT / ".github/workflows/main.yml").read_text()
WORKFLOW = yaml.safe_load(RAW)
JOBS = WORKFLOW["jobs"]
TRIAL_ACTION = "./.github/actions/trial"
TRIAL_STEPS = yaml.safe_load((ROOT / TRIAL_ACTION / "action.yml").read_text())["runs"][
    "steps"
]
PUBLISH = "needs.resolve-version.result == 'success'"
ON_MAIN = "github.ref == 'refs/heads/main'"


def condition(job: str) -> str:
    return " ".join(JOBS[job]["if"].split())


def steps():
    for name, job in JOBS.items():
        for step in job.get("steps", []):
            yield name, step


def test_dispatch_takes_an_optional_release_as():
    dispatch = WORKFLOW[True]["workflow_dispatch"]  # YAML 1.1 reads `on` as True
    release_as = dispatch["inputs"]["release_as"]
    assert release_as["type"] == "string" and release_as["required"] is False
    assert set(WORKFLOW[True]) == {"push", "pull_request", "workflow_dispatch"}
    assert WORKFLOW[True]["push"] == {"branches": ["main"]}


def test_resolve_version_runs_only_on_a_release_run():
    gate = condition("resolve-version")
    assert ON_MAIN in gate
    assert (
        "(github.event_name == 'push' || github.event_name == 'workflow_dispatch')"
        in gate
    )
    for needed in ("lint", "dependency-audit", "test-python", "test-cockpit"):
        assert f"needs.{needed}.result == 'success'" in gate


def test_inputs_never_reach_a_script_unquoted():
    for name, step in steps():
        assert "inputs." not in step.get("run", ""), name
    bump = next(s for s in JOBS["resolve-version"]["steps"] if s.get("id") == "bump")
    assert bump["env"]["RELEASE_AS"] == "${{ inputs.release_as }}"
    assert '--release-as "$RELEASE_AS"' in bump["run"]


def test_the_old_event_name_push_predicate_is_gone():
    assert "github.event_name != 'pull_request'" not in RAW
    assert "github.event_name == 'push' &&" not in RAW.replace(
        "(github.event_name == 'push' || github.event_name == 'workflow_dispatch') &&",
        "",
    )


def test_every_image_push_login_and_release_tag_keys_off_the_gate():
    pushes = logins = tags = 0
    for name, step in steps():
        uses = step.get("uses", "")
        with_ = step.get("with", {})
        if uses.startswith("docker/build-push-action@"):
            pushes += 1
            assert with_["push"] == "${{ " + PUBLISH + " }}", name
        if uses.startswith("docker/metadata-action@"):
            for line in with_["tags"].splitlines():
                if "type=raw" in line:
                    tags += 1
                    assert line.strip().endswith("enable=${{ " + PUBLISH + " }}"), name
        if uses.startswith("docker/login-action@") and name.startswith("build-"):
            if name.startswith("build-agent-vm-base"):
                continue  # pulls stage1 on every run; its pushes are gated below
            logins += 1
            assert step["if"] == PUBLISH, name
    assert pushes >= 14 and logins >= 12 and tags >= 28


def test_the_vm_base_jobs_publish_only_on_a_release():
    stage1 = condition("build-agent-vm-base-stage1")
    assert ON_MAIN in stage1 and PUBLISH in stage1
    stage2 = {s.get("name", ""): s for s in JOBS["build-agent-vm-base"]["steps"]}
    pull = stage2["Pull stage1 containerDisk and extract qcow2"]
    assert pull["env"]["PUBLISH"] == "${{ " + PUBLISH + " }}"
    build = next(s for n, s in stage2.items() if "containerDisk image" in n)
    assert build["env"]["PUBLISH"] == "${{ " + PUBLISH + " }}"
    assert 'if [ "$PUBLISH" = true ]; then' in build["run"]
    assert "docker push" in build["run"].split('if [ "$PUBLISH" = true ]; then')[1]


@pytest.mark.parametrize(
    "job", ["release-chart", "trial-images", "publish-release", "github-release"]
)
def test_publication_jobs_are_guarded_by_ref_and_gate(job):
    gate = condition(job)
    assert ON_MAIN in gate and PUBLISH in gate
    assert "always() && !cancelled()" in gate


def test_builds_still_run_as_validation_when_the_gate_is_skipped():
    for name, job in JOBS.items():
        if name.startswith("build-") and name != "build-agent-vm-base-stage1":
            assert "needs.resolve-version.result == 'skipped'" in condition(name), name


def test_the_tag_message_is_what_next_version_counts():
    script = "\n".join(s.get("run", "") for s in JOBS["publish-release"]["steps"])
    assert '-m "Release ${{ needs.resolve-version.outputs.tag }}"' in script
    tag_step = script.index("git push origin")
    assert tag_step > script.index("helm push"), "the tag goes after the chart"


def test_notes_are_rendered_before_any_build_and_published_after_the_tag():
    resolve = JOBS["resolve-version"]
    rendered = "\n".join(s.get("run", "") for s in resolve["steps"])
    assert "scripts/release/release_notes.py" in rendered
    upload = next(
        s
        for s in resolve["steps"]
        if s.get("uses", "").startswith("actions/upload-artifact@")
    )
    assert upload["with"]["name"] == "release-notes"
    assert upload["with"]["if-no-files-found"] == "error"
    for output in ("version", "tag", "previous_tag", "title"):
        assert output in resolve["outputs"]

    release = JOBS["github-release"]
    assert set(release["needs"]) == {"resolve-version", "publish-release"}
    assert release["permissions"] == {"contents": "write"}
    download = next(
        s
        for s in release["steps"]
        if s.get("uses", "").startswith("actions/download-artifact@")
    )
    assert download["with"]["name"] == "release-notes"
    create = release["steps"][-1]
    assert create["env"]["TITLE"] == "${{ needs.resolve-version.outputs.title }}"
    run = " ".join(create["run"].split())
    assert re.search(r'gh release create "\$TAG" --verify-tag --latest', run)
    # A release is never created as a draft or a pre-release. The one use of
    # the flag is publishing a draft that an interrupted upload left behind.
    assert "--prerelease" not in run
    assert "--draft" not in run.replace('gh release edit "$TAG" --draft=false', "")


def test_the_preview_is_read_only_and_pr_only():
    preview = JOBS["release-preview"]
    assert preview["if"] == "github.event_name == 'pull_request'"
    assert preview["permissions"] == {"contents": "read"}
    assert not preview.get("needs")
    assert all(
        not s.get("uses", "").startswith(("docker/", "actions/upload-artifact@"))
        for s in preview["steps"]
    )


def test_both_trials_run_on_fresh_read_only_hosts_before_any_trial_push():
    package = JOBS["release-chart"]
    trial = JOBS["trial-images"]
    publish = JOBS["publish-release"]
    assert package["permissions"] == {"contents": "read", "packages": "read"}
    assert "release-chart" in trial["needs"]
    assert "needs.release-chart.result == 'success'" in condition("trial-images")
    assert trial["permissions"] == {"contents": "read"}
    assert trial["runs-on"] == "ubuntu-latest"
    assert trial["strategy"]["fail-fast"] is False
    assert {row["variant"] for row in trial["strategy"]["matrix"]["include"]} == {
        "connected",
        "offline",
    }
    assert not trial.get("continue-on-error")
    assert not any(step.get("continue-on-error") for step in trial["steps"])
    assert not any(
        step.get("uses", "").startswith("docker/login") for step in trial["steps"]
    )
    assert trial["steps"][0]["with"]["persist-credentials"] is False
    assert set(publish["needs"]) == {"resolve-version", "release-chart", "trial-images"}
    assert "needs.trial-images.result == 'success'" in condition("publish-release")
    assert "needs.publish-release.result == 'success'" in condition("github-release")
    runs = "\n".join(step.get("run", "") for step in publish["steps"])
    assert "docker run" not in runs and "build-trial" not in runs
    assert runs.index("load offline") < runs.index("push connected")
    assert runs.index("push offline") < runs.index("helm push")


def test_the_tested_chart_is_the_published_chart():
    package = JOBS["release-chart"]
    runs = "\n".join(s.get("run", "") for s in package["steps"])
    assert (
        runs.index("verify_chart_images.py")
        < runs.index("helm package")
        < runs.index("sha256sum dist/superhuman-remote-worker")
    )
    assert "helm push" not in runs
    assert package["steps"][-1]["with"]["name"] == "srw-release-chart"
    assert package["steps"][-1]["with"]["if-no-files-found"] == "error"
    for job in ("trial-images", "publish-release"):
        steps = JOBS[job]["steps"]
        assert any(s.get("with", {}).get("name") == "srw-release-chart" for s in steps)
        assert (
            JOBS[job]["env"]["CHART_SHA256"]
            == "${{ needs.release-chart.outputs.sha256 }}"
        )
        checksum = next(
            i for i, s in enumerate(steps) if "sha256sum --check" in s.get("run", "")
        )
        consumer = next(
            i
            for i, s in enumerate(steps)
            if s.get("uses") == TRIAL_ACTION or "trial.sh load" in s.get("run", "")
        )
        assert checksum < consumer
    trial = TRIAL_STEPS
    assert not any(step.get("continue-on-error") for step in trial)
    assert not any(
        "docker/login" in step.get("uses", "") or "docker push" in step.get("run", "")
        for step in trial
    )
    build = next(s for s in trial if "build-trial.py" in s.get("run", ""))
    smoke = next(s for s in trial if "trial.sh test" in s.get("run", ""))
    assert "if [[ $VARIANT == offline ]]; then args+=(--preloaded)" in build["run"]
    assert '"$CHART" --tag "$TRIAL_IMAGE"' in build["run"]
    assert "if" not in build and "if" not in smoke
    assert trial.index(build) < trial.index(smoke)


def test_trial_uses_the_hosted_browser_with_the_locked_playwright_client():
    # Playwright 1.59 cannot install its browser on the Ubuntu 26.04 runner.
    commands = "\n".join(step.get("run", "") for step in TRIAL_STEPS)
    assert "npm ci" in commands
    assert "playwright install" not in commands
    smoke = next(s for s in TRIAL_STEPS if "trial.sh test" in s.get("run", ""))
    assert smoke["env"]["TRIAL_BROWSER_CHANNEL"] == "chrome"
    verify = (ROOT / "tests/e2e/trial/verify.cjs").read_text()
    assert "channel: process.env.TRIAL_BROWSER_CHANNEL" in verify


@pytest.mark.parametrize(
    ("variant", "flag"),
    [
        ("connected", "PUBLISH_TRIAL_IMAGE"),
        ("offline", "PUBLISH_TRIAL_OFFLINE_IMAGE"),
    ],
)
def test_image_transfer_and_publication_require_variant_approval(variant, flag):
    package = JOBS["release-chart"]
    assert package["outputs"][variant] == "${{ vars." + flag + " }}"
    matrix = JOBS["trial-images"]["strategy"]["matrix"]["include"]
    row = next(item for item in matrix if item["variant"] == variant)
    assert row["publish"] == "${{ needs.release-chart.outputs." + variant + " }}"
    assert row["image"] == "${{ needs.release-chart.outputs." + variant + "_ref }}"
    steps = JOBS["trial-images"]["steps"]
    smoke = next(i for i, s in enumerate(steps) if s.get("uses") == TRIAL_ACTION)
    assert "if" not in steps[smoke]
    gated = []
    for i, step in enumerate(steps):
        if (
            "trial.sh export" in step.get("run", "")
            or step.get("with", {}).get("path") == "dist/trial/"
        ):
            assert i > smoke and step["if"] == "matrix.publish == 'true'"
            gated.append(step)
    assert len(gated) == 2
    publish = JOBS["publish-release"]
    assert publish["env"][variant.upper()] == row["image"]
    transfer = [
        s
        for s in publish["steps"]
        if s.get("with", {}).get("name") == "trial-image-" + variant
        or any(
            "trial.sh " + op + " " + variant in s.get("run", "")
            for op in ("load", "push")
        )
    ]
    assert len(transfer) == 3
    assert all(
        s["if"] == f"needs.release-chart.outputs.{variant} == 'true'" for s in transfer
    )
    assert publish["outputs"][variant] == "${{ steps." + variant + ".outputs.pin }}"


def test_dev_exercises_both_variants_without_making_trial_edits_trigger_fleet():
    jobs = yaml.safe_load((ROOT / ".github/workflows/develop.yml").read_text())["jobs"]
    trial = jobs["trial-images"]
    assert trial["permissions"] == {"contents": "read"}
    assert trial["runs-on"] == "ubuntu-latest"
    assert "github.event_name == 'push'" in trial["if"]
    assert "github.ref == 'refs/heads/develop'" in trial["if"]
    assert "needs.changes.outputs.trial == 'true'" in trial["if"]
    assert trial["strategy"]["matrix"]["variant"] == ["connected", "offline"]
    assert trial["steps"][-1]["uses"] == TRIAL_ACTION
    assert not any(
        "trial.sh push" in s.get("run", "") or "trial.sh export" in s.get("run", "")
        for s in trial["steps"]
    )
    chart = jobs["deploy-experimental"]["steps"]
    decision = next(s for s in chart if s.get("id") == "publish")
    package = next(s for s in chart if "helm package" in s.get("run", ""))
    push = next(s for s in chart if "helm push" in s.get("run", ""))
    assert "needs.changes.outputs.chart" in decision["if"]
    assert "needs.changes.outputs.trial" not in decision["if"]
    assert "needs.changes.outputs.trial == 'true'" in package["if"]
    assert push["if"] == "steps.publish.outputs.enabled == 'true'"
    assert chart.index(decision) < chart.index(package) < chart.index(push)
