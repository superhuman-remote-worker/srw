"""What proves that a workspace is over (``workspace_has_ended``).

Only a proof allows the recovery of a Job to delete its Pod: without a volume
the home folder goes with it.
"""

from types import SimpleNamespace
from unittest.mock import Mock
from uuid import uuid4

import pytest
from kubernetes.client.exceptions import ApiException

from orchestrator.services.container_provisioner import ContainerProvisioner
from orchestrator.services.workspace_lifecycle import WorkspaceOwner

OWNER = WorkspaceOwner.job(str(uuid4()))
RUNTIME = str(uuid4())
RUNS = SimpleNamespace(waiting=None, running=SimpleNamespace(), terminated=None)
ENDED = SimpleNamespace(
    waiting=None,
    running=None,
    terminated=SimpleNamespace(
        exit_code=137, reason="Error", started_at=None, finished_at=None
    ),
)


def pod(*, uid=RUNTIME, phase="Running", workspace=RUNS, sidecar=None, ready=True):
    statuses = [SimpleNamespace(name="workspace", state=workspace, ready=ready)]
    sidecars = (
        [SimpleNamespace(name="srw-cloud-mount", state=sidecar, ready=True)]
        if sidecar
        else []
    )
    return SimpleNamespace(
        metadata=SimpleNamespace(
            uid=uid, deletion_timestamp=None, labels={}, finalizers=[]
        ),
        spec=SimpleNamespace(
            containers=[SimpleNamespace(name="workspace", resources=None)],
            init_containers=[SimpleNamespace(name=s.name) for s in sidecars],
            ephemeral_containers=[],
            node_name="node-1",
        ),
        status=SimpleNamespace(
            phase=phase,
            container_statuses=statuses,
            init_container_statuses=sidecars,
            ephemeral_container_statuses=[],
        ),
    )


def record(**changes):
    return {
        "namespace": "workspaces",
        "pod_name": OWNER.pod_name,
        "_runtime_incarnation": RUNTIME,
        **changes,
    }


async def asked(answer, workspace=None, *, ask=None, available=True):
    provisioner = ContainerProvisioner()
    provisioner._k8s_available = available
    provisioner._namespace = "workspaces"
    read = (
        Mock(side_effect=answer)
        if isinstance(answer, BaseException)
        else Mock(return_value=answer)
    )
    provisioner._core_api = SimpleNamespace(read_namespaced_pod=read)
    if ask is not None:
        return await ask(provisioner), read
    over = await provisioner.workspace_has_ended(
        OWNER, record() if workspace is None else workspace
    )
    return over, read


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "answer",
    [
        pytest.param(ApiException(status=404), id="gone"),
        pytest.param(pod(uid=str(uuid4())), id="replaced"),
        pytest.param(pod(phase="Failed", workspace=ENDED), id="stopped"),
        pytest.param(pod(workspace=ENDED, sidecar=RUNS), id="sidecar_still_drains"),
    ],
)
async def test_the_cluster_proves_the_end(answer):
    over, read = await asked(answer)
    assert over is True
    assert read.call_args.kwargs["name"] == OWNER.pod_name
    assert read.call_args.kwargs["namespace"] == "workspaces"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "answer",
    [
        pytest.param(pod(), id="ready"),
        pytest.param(pod(ready=False), id="not_ready"),
        # The node is cut off: nobody knows what its containers do.
        pytest.param(pod(phase="Unknown", ready=False), id="node_lost"),
    ],
)
async def test_a_pod_that_is_there_is_not_over(answer):
    assert (await asked(answer))[0] is False


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "answer",
    [
        TimeoutError(),
        ConnectionError(),
        ApiException(status=0),
        ApiException(status=403),
        ApiException(status=500),
        pod(uid=None),
    ],
)
async def test_no_answer_is_no_proof(answer):
    assert (await asked(answer))[0] is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "changed",
    [
        {"namespace": None},
        {"namespace": "another-namespace"},
        {"pod_name": None},
        {"pod_name": "another-pod"},
        {"_runtime_incarnation": None},
    ],
)
async def test_a_record_that_does_not_name_this_pod_is_not_asked_about(changed):
    """A 404 for a name proves something only where the record says the Pod is."""
    over, read = await asked(ApiException(status=404), record(**changed))
    assert over is None
    read.assert_not_called()
