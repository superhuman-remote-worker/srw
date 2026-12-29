"""The container idle release switch and wait period reach the orchestrator."""

import subprocess

import pytest
import yaml

from tests.test_helm_vm_workspace_recovery import _env, _orchestrator
from tests.test_manifest_hosting_helm import ROOT, render

ENABLED = "CONTAINER_IDLE_RELEASE_ENABLED"
WAIT = "CONTAINER_IDLE_RELEASE_WAIT_MINUTES"
MAX_FAILURES = "CONTAINER_IDLE_RELEASE_MAX_FAILURES"


def test_switch_is_off_and_wait_is_fifteen_by_default():
    rendered = render()
    env = _env(rendered, _orchestrator(rendered))
    assert env[ENABLED] == "false"
    assert env[WAIT] == "15"


def test_values_reach_the_orchestrator():
    rendered = render(
        "orchestrator.containerIdleRelease.enabled=true",
        "orchestrator.containerIdleRelease.waitMinutes=3",
    )
    env = _env(rendered, _orchestrator(rendered))
    assert env[ENABLED] == "true"
    assert env[WAIT] == "3"


def test_switch_does_not_turn_on_other_flags():
    rendered = render("orchestrator.containerIdleRelease.enabled=true")
    env = _env(rendered, _orchestrator(rendered))
    assert env["WORKSPACE_CLEANUP_RECONCILIATION_ENABLED"] == "false"
    assert env["WORKSPACE_IDLE_RELEASE_ENABLED"] == "false"


def _checksum(rendered):
    deployment = _orchestrator(rendered)
    return deployment["spec"]["template"]["metadata"]["annotations"][
        "checksum/container-idle-release"
    ]


def test_a_change_replaces_the_orchestrator_pod():
    default = render()
    changed = render("orchestrator.containerIdleRelease.waitMinutes=3")
    assert _checksum(default) != _checksum(changed)


def _config_map(rendered):
    return next(
        document["data"]
        for document in rendered
        if document.get("kind") == "ConfigMap" and MAX_FAILURES in document["data"]
    )


def test_the_failure_bound_past_the_mark_is_five_by_default():
    rendered = render()
    assert _config_map(rendered)[MAX_FAILURES] == "5"
    assert _env(rendered, _orchestrator(rendered))[MAX_FAILURES] == "5"


def test_the_failure_bound_past_the_mark_reaches_the_orchestrator():
    default = render()
    changed = render("orchestrator.containerIdleRelease.maxFailuresPastMark=3")
    assert _env(changed, _orchestrator(changed))[MAX_FAILURES] == "3"
    assert _checksum(default) != _checksum(changed)


START_DEADLINE = "CONTAINER_RESTORE_START_DEADLINE_SECONDS"


def test_the_restore_start_deadline_is_nine_hundred_seconds_by_default():
    rendered = render()
    assert _config_map(rendered)[START_DEADLINE] == "900"
    assert _env(rendered, _orchestrator(rendered))[START_DEADLINE] == "900"


def test_the_restore_start_deadline_reaches_the_orchestrator():
    default = render()
    changed = render(
        "orchestrator.containerIdleRelease.restoreStartDeadlineSeconds=600"
    )
    assert _config_map(changed)[START_DEADLINE] == "600"
    assert _env(changed, _orchestrator(changed))[START_DEADLINE] == "600"
    assert _checksum(default) != _checksum(changed)


def test_the_restore_start_deadline_does_not_need_the_switch():
    # It applies to every restore, whether or not idle release is on.
    rendered = render(
        "orchestrator.containerIdleRelease.enabled=false",
        "orchestrator.containerIdleRelease.restoreStartDeadlineSeconds=1200",
    )
    assert _env(rendered, _orchestrator(rendered))[START_DEADLINE] == "1200"


def test_a_missing_idle_release_block_renders_the_default_deadline():
    rendered = render("orchestrator.containerIdleRelease=null")
    assert _env(rendered, _orchestrator(rendered))[START_DEADLINE] == "900"


@pytest.mark.parametrize(
    ("settings", "on"),
    [
        ([], True),
        (["orchestrator.jobFinalSave.enabled=false"], False),
        (["orchestrator.jobFinalSave.enabled=true"], True),
        # Values from before it was there (--reuse-values) do not turn it off.
        (["orchestrator.jobFinalSave=null"], True),
        (["orchestrator.jobFinalSave.enabled=null"], True),
    ],
    ids=["default", "off", "on", "block_null", "enabled_unset"],
)
def test_the_save_at_a_jobs_end_is_on_unless_it_is_turned_off(
    settings, on, monkeypatch
):
    from orchestrator.services.job_final_save import job_final_save_enabled

    rendered = render(*settings)
    value = _env(rendered, _orchestrator(rendered))["JOB_FINAL_SAVE_ENABLED"]
    monkeypatch.setenv("JOB_FINAL_SAVE_ENABLED", value)
    assert job_final_save_enabled() is on


RECLAIM_ON_IDLE = "WORKSPACE_RECLAIM_ON_IDLE"


def test_reclaim_on_idle_is_gone():
    rendered = render()
    assert RECLAIM_ON_IDLE not in _env(rendered, _orchestrator(rendered))
    assert RECLAIM_ON_IDLE not in _config_map(rendered)


def test_a_leftover_reclaim_on_idle_value_still_renders():
    rendered = render("workspace.reclaimOnIdle=true", check=True)
    assert RECLAIM_ON_IDLE not in _env(rendered, _orchestrator(rendered))
    assert RECLAIM_ON_IDLE not in _config_map(rendered)


@pytest.mark.parametrize(
    ("settings", "expected"),
    [
        (["orchestrator.containerIdleRelease.waitMinutes=0"], ("false", "15")),
        (["orchestrator.containerIdleRelease=null"], ("false", "15")),
        (
            [
                "orchestrator.containerIdleRelease.enabled=null",
                "orchestrator.containerIdleRelease.waitMinutes=3",
            ],
            ("false", "3"),
        ),
    ],
    ids=["wait_zero", "block_null", "enabled_unset"],
)
def test_missing_or_zero_values_render_the_defaults(settings, expected):
    rendered = render(*settings)
    env = _env(rendered, _orchestrator(rendered))
    assert (env[ENABLED], env[WAIT]) == expected


def _snapshot_tmp(rendered):
    pod = _orchestrator(rendered)["spec"]["template"]["spec"]
    volumes = [v for v in pod["volumes"] if "emptyDir" in v and "snapshot" in v["name"]]
    assert len(volumes) == 1
    mounts = [
        m
        for m in pod["containers"][0]["volumeMounts"]
        if m["name"] == volumes[0]["name"]
    ]
    assert len(mounts) == 1
    return volumes[0], mounts[0]


def _size_limit(rendered):
    return _snapshot_tmp(rendered)[0]["emptyDir"]["sizeLimit"]


def test_orchestrator_has_a_bounded_snapshot_tmp_volume():
    rendered = render()
    volume, mount = _snapshot_tmp(rendered)
    assert volume["emptyDir"]["sizeLimit"] == "50Gi"
    assert mount["mountPath"] == "/var/lib/srw-snapshot-tmp"
    env = _env(rendered, _orchestrator(rendered))
    assert env["SNAPSHOT_TMPDIR"] == "/var/lib/srw-snapshot-tmp"
    changed = render("orchestrator.snapshotTmp.sizeLimit=8Gi")
    assert _size_limit(changed) == "8Gi"


@pytest.mark.parametrize(
    ("settings", "expected"),
    [
        ([], "50Gi"),
        (["s3.snapshotMaxSizeGb=5"], "32Gi"),
        (["s3.snapshotMaxSizeGb=20"], "100Gi"),
        (["s3.snapshotMaxSizeGb=100"], "500Gi"),
        (["orchestrator.snapshotTmp.sizeLimit=5Gi"], "5Gi"),
        (
            ["orchestrator.snapshotTmp.sizeLimit=5Gi", "s3.snapshotMaxSizeGb=100"],
            "5Gi",
        ),
        (
            ["orchestrator.snapshotTmp.sizeLimit=null", "s3.snapshotMaxSizeGb=20"],
            "100Gi",
        ),
        (["orchestrator.snapshotTmp.sizeLimit=", "s3.snapshotMaxSizeGb=20"], "100Gi"),
        (["orchestrator.snapshotTmp=null", "s3.snapshotMaxSizeGb=20"], "100Gi"),
        # Unset, the orchestrator reads its own default of 10.
        (["s3.snapshotMaxSizeGb=null"], "50Gi"),
    ],
    ids=[
        "default",
        "max_5",
        "max_20",
        "max_100",
        "explicit",
        "explicit_wins_over_derived",
        "limit_null",
        "limit_empty",
        "block_null",
        "max_unset",
    ],
)
def test_snapshot_tmp_limit_follows_the_largest_snapshot(settings, expected):
    assert _size_limit(render(*settings)) == expected


def _render_with_values(tmp_path, values, *, check=True):
    """Render with a values file, which keeps YAML's string and number kinds
    (``--set`` turns ``20`` into an integer)."""
    path = tmp_path / "values.yaml"
    path.write_text(yaml.safe_dump(values))
    result = subprocess.run(
        [
            "helm",
            "template",
            "native-test",
            str(ROOT / "helm"),
            "-n",
            "control-plane",
            "-f",
            str(ROOT / "helm/ci/test-values.yaml"),
            "-f",
            str(path),
        ],
        capture_output=True,
        text=True,
        check=check,
    )
    if not check:
        return result
    return [doc for doc in yaml.safe_load_all(result.stdout) if doc]


@pytest.mark.parametrize(
    ("given", "expected"),
    [("20", "100Gi"), (20, "100Gi"), (20.0, "100Gi"), (0, "32Gi"), (2000, "10000Gi")],
    ids=["string", "integer", "float", "zero", "large"],
)
def test_snapshot_max_size_may_be_a_string_or_a_number(tmp_path, given, expected):
    rendered = _render_with_values(tmp_path, {"s3": {"snapshotMaxSizeGb": given}})
    assert _size_limit(rendered) == expected


def _refusal(given):
    return f's3.snapshotMaxSizeGb must be a whole number of GiB, got "{given}"'


@pytest.mark.parametrize(
    "given",
    ["lots", "20Gi", "-5", -5, "12.5", 12.5],
    ids=[
        "word",
        "unit",
        "negative_string",
        "negative_number",
        "decimal_string",
        "decimal_number",
    ],
)
def test_a_snapshot_max_size_that_is_not_a_number_fails_the_render(tmp_path, given):
    result = _render_with_values(
        tmp_path, {"s3": {"snapshotMaxSizeGb": given}}, check=False
    )
    assert result.returncode != 0
    assert _refusal(given) in result.stderr


def test_a_decimal_snapshot_size_fails_even_with_an_explicit_tmp_limit(tmp_path):
    result = _render_with_values(
        tmp_path,
        {
            "orchestrator": {"snapshotTmp": {"sizeLimit": "50Gi"}},
            "s3": {"snapshotMaxSizeGb": "12.5"},
        },
        check=False,
    )
    assert result.returncode != 0
    assert _refusal("12.5") in result.stderr


@pytest.mark.parametrize(
    ("given", "expected"),
    [
        (20.0, "20"),
        (20, "20"),
        ("20", "20"),
        (10, "10"),
        (0, "0"),
        (2000, "2000"),
        # A values file hands numbers over as floats; a large one must not
        # reach the orchestrator in scientific notation.
        (1000000, "1000000"),
        # Unset or empty, the orchestrator's own default.
        (None, "10"),
        ("", "10"),
    ],
    ids=[
        "float",
        "integer",
        "string",
        "ten",
        "zero",
        "large",
        "very_large",
        "unset",
        "empty",
    ],
)
def test_the_snapshot_size_reaches_the_orchestrator_as_a_whole_number(
    tmp_path, given, expected
):
    rendered = _render_with_values(tmp_path, {"s3": {"snapshotMaxSizeGb": given}})
    env = _env(rendered, _orchestrator(rendered))
    assert env["SNAPSHOT_MAX_SIZE_GB"] == expected


@pytest.mark.parametrize(
    ("setting", "expected"),
    [("s3.snapshotMaxSizeGb=20", "20"), ("s3.snapshotMaxSizeGb=null", "10")],
    ids=["integer", "unset"],
)
def test_a_snapshot_size_set_on_the_command_line_reaches_the_orchestrator(
    setting, expected
):
    """``--set`` hands an integer over as an integer, not a float."""
    rendered = render(setting)
    env = _env(rendered, _orchestrator(rendered))
    assert env["SNAPSHOT_MAX_SIZE_GB"] == expected
