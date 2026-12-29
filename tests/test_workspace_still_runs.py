"""What a Delete says about a workspace it could not release (``workspace_still_runs``).

Only the cluster that shows a running container of this very Pod is a yes.
"""

from types import SimpleNamespace
from uuid import uuid4

import pytest
from kubernetes.client.exceptions import ApiException

from tests.test_workspace_has_ended import ENDED, OWNER, RUNS, RUNTIME, asked, pod


async def still_runs(answer, **changes):
    return await asked(
        answer,
        ask=lambda provisioner: provisioner.workspace_still_runs(
            OWNER, runtime_incarnation=RUNTIME
        ),
        **changes,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "answer",
    [
        pytest.param(pod(), id="ready"),
        pytest.param(pod(ready=False), id="not_ready"),
        pytest.param(pod(workspace=ENDED, sidecar=RUNS), id="only_a_sidecar"),
    ],
)
async def test_a_container_runs(answer):
    yes, read = await still_runs(answer)
    assert yes is True
    assert read.call_args.kwargs["name"] == OWNER.pod_name
    assert read.call_args.kwargs["namespace"] == "workspaces"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "answer",
    [
        pytest.param(pod(phase="Failed", workspace=ENDED), id="ended"),
        pytest.param(pod(uid=str(uuid4())), id="another_pod"),
        pytest.param(pod(uid=None), id="no_uid"),
        pytest.param(ApiException(status=404), id="gone"),
        pytest.param(ApiException(status=500), id="error"),
        pytest.param(TimeoutError(), id="no_answer"),
        pytest.param(
            SimpleNamespace(
                metadata=SimpleNamespace(uid=RUNTIME),
                status=SimpleNamespace(phase="Pending", container_statuses=None),
            ),
            id="not_started",
        ),
    ],
)
async def test_nothing_shows_that_one_runs(answer):
    assert (await still_runs(answer))[0] is False


@pytest.mark.asyncio
async def test_without_kubernetes_nobody_is_asked():
    yes, read = await still_runs(pod(), available=False)
    assert yes is False
    read.assert_not_called()
