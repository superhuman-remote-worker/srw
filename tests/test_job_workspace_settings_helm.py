"""The chart values for a job's workspace that did not start or was not saved."""

import shutil
import subprocess

import pytest

from tests.test_helm_vm_workspace_recovery import _env, _orchestrator
from tests.test_manifest_hosting_helm import render

pytestmark = pytest.mark.skipif(shutil.which("helm") is None, reason="Helm is absent")

CHECKSUM = "checksum/job-workspace-settings"


def _checksum(rendered):
    deployment = _orchestrator(rendered)
    return deployment["spec"]["template"]["metadata"]["annotations"][CHECKSUM]


def test_a_timed_out_start_is_retried_twice_by_default():
    rendered = render()
    assert _env(rendered, _orchestrator(rendered))["WORKSPACE_START_RETRIES"] == "2"


@pytest.mark.parametrize("value", ["0", "5"])
def test_the_start_retries_reach_the_orchestrator_zero_too(value):
    rendered = render(f"workspace.startRetries={value}")
    assert _env(rendered, _orchestrator(rendered))["WORKSPACE_START_RETRIES"] == value
    assert _checksum(rendered) != _checksum(render())


@pytest.mark.parametrize("value", ["-1", "1.5"])
def test_the_start_retries_are_a_whole_number(value):
    with pytest.raises(subprocess.CalledProcessError):
        render(f"workspace.startRetries={value}")


def test_an_unsaved_workspace_is_kept_for_a_week_by_default():
    rendered = render()
    assert _env(rendered, _orchestrator(rendered))["WORKSPACE_UNSAVED_KEEP_DAYS"] == "7"


@pytest.mark.parametrize("value", ["0", "30"])
def test_the_keep_days_reach_the_orchestrator_zero_too(value):
    rendered = render(f"workspace.unsavedKeepDays={value}")
    env = _env(rendered, _orchestrator(rendered))
    assert env["WORKSPACE_UNSAVED_KEEP_DAYS"] == value
    assert _checksum(rendered) != _checksum(render())


@pytest.mark.parametrize("value", ["-1", "1.5"])
def test_the_keep_days_are_a_whole_number(value):
    with pytest.raises(subprocess.CalledProcessError):
        render(f"workspace.unsavedKeepDays={value}")
