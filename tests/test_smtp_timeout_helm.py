"""The chart value for the longest time that sending one e-mail may take."""

import shutil
import subprocess

import pytest

from tests.test_helm_vm_workspace_recovery import _env, _orchestrator
from tests.test_manifest_hosting_helm import render

pytestmark = pytest.mark.skipif(shutil.which("helm") is None, reason="Helm is absent")


@pytest.mark.parametrize(
    ("overrides", "seconds"),
    [
        ((), "20"),
        (("email.smtp.timeoutSeconds=0",), "0"),
        (("email.smtp.timeoutSeconds=60",), "60"),
    ],
)
def test_the_smtp_timeout_reaches_the_orchestrator(overrides, seconds):
    rendered = render(*overrides)
    assert _env(rendered, _orchestrator(rendered))["SMTP_TIMEOUT_SECONDS"] == seconds


def test_a_negative_timeout_is_refused():
    with pytest.raises(subprocess.CalledProcessError):
        render("email.smtp.timeoutSeconds=-1")
