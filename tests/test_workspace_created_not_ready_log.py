"""What a creation logs when its Pod is not Ready at the end of the observation.

With startup tracking the observation is one look at the Pod right after its
create; the start is then followed in the background. That is the normal path,
not a timeout, so it must not be logged as one.
"""

import logging
from uuid import uuid4

import pytest

from orchestrator.services.container_provisioner import (
    ContainerProvisioner,
    _PreparedWorkspaceCreation,
)
from orchestrator.services.workspace_lifecycle import WorkspaceOwner

LOGGER = "orchestrator.services.container_provisioner"
TIMEOUT_TEXT = "not ready within"


def _prepared(*, pvc_reattach: bool = False) -> _PreparedWorkspaceCreation:
    owner = WorkspaceOwner.session(str(uuid4()))

    async def authority() -> bool:
        return True

    return _PreparedWorkspaceCreation(
        owner=owner,
        _creation_reservation={"id": str(uuid4()), "claim_token": 1},
        strict_stateless=True,
        stateless_creation_generation=str(uuid4()),
        pod_name=owner.pod_name,
        runtime_incarnation=str(uuid4()),
        network_tier="standard",
        pvc_name=None,
        seed_cm=None,
        pvc_reattach=pvc_reattach,
        seed_needs_state=False,
        mutation_authority=authority,
        namespace="srw",
        pull_image=None,
    )


def _records(caplog):
    return [r for r in caplog.records if r.name == LOGGER]


@pytest.mark.asyncio
async def test_a_pod_looked_at_once_right_after_create_is_not_a_timeout(caplog):
    provisioner = ContainerProvisioner()
    prepared = _prepared()

    with caplog.at_level(logging.INFO, logger=LOGGER):
        assert await provisioner._complete_prepared_workspace(
            prepared, pod_ip=None, observed_for=0.03
        )

    records = _records(caplog)
    assert [r.levelno for r in records] == [logging.INFO]
    message = records[0].getMessage()
    assert "not Ready yet" in message and prepared.pod_name in message
    assert TIMEOUT_TEXT not in message


@pytest.mark.asyncio
@pytest.mark.parametrize("observed_for", [120.0, 600.0, None])
async def test_a_wait_that_used_its_budget_is_still_a_warning(caplog, observed_for):
    """The readiness wait of a creation without startup tracking returns only
    when its budget is spent; a caller that did not time the wait gets the
    warning too."""
    provisioner = ContainerProvisioner()
    prepared = _prepared()

    with caplog.at_level(logging.INFO, logger=LOGGER):
        assert await provisioner._complete_prepared_workspace(
            prepared, pod_ip=None, observed_for=observed_for
        )

    records = _records(caplog)
    assert [r.levelno for r in records] == [logging.WARNING]
    assert TIMEOUT_TEXT in records[0].getMessage()


@pytest.mark.asyncio
async def test_a_reattach_is_late_only_after_its_longer_budget(caplog):
    provisioner = ContainerProvisioner()
    budget = provisioner._reattach_ready_timeout
    assert budget > 120

    with caplog.at_level(logging.INFO, logger=LOGGER):
        await provisioner._complete_prepared_workspace(
            _prepared(pvc_reattach=True), pod_ip=None, observed_for=150.0
        )
        await provisioner._complete_prepared_workspace(
            _prepared(pvc_reattach=True), pod_ip=None, observed_for=float(budget)
        )

    assert [r.levelno for r in _records(caplog)] == [logging.INFO, logging.WARNING]
