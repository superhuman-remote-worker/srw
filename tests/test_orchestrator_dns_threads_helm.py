"""Slow name lookups must not hold up the orchestrator's database connects."""

import shutil

import pytest

from tests.test_helm_vm_workspace_recovery import _orchestrator
from tests.test_manifest_hosting_helm import render


@pytest.mark.skipif(shutil.which("helm") is None, reason="Helm is not installed")
def test_the_orchestrator_has_threads_to_spare_for_slow_lookups():
    """uvloop resolves names on libuv's pool, four threads unless this is set.
    Four lookups that wait for a dead upstream DNS would fill it, and the next
    connect to PostgreSQL would time out behind them."""
    container = next(
        c
        for c in _orchestrator(render())["spec"]["template"]["spec"]["containers"]
        if c["name"] == "orchestrator"
    )
    assert [e for e in container["env"] if e["name"] == "UV_THREADPOOL_SIZE"] == [
        {"name": "UV_THREADPOOL_SIZE", "value": "32"}
    ]
