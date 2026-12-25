"""A message to a Session whose Pod is being taken away from outside.

A drain or an eviction deletes the Pod: it stops for up to its grace time, then
stays, held by SRW's finalizer, with every container ended. The person's message
is claimed while the Pod still stops, and the claimant asks for the workspace
again and again. Nothing but that wait notices the end of the Pod, so it has to
start the repair: a new Pod on the same volume.

The admission, the claim, the workspace poll, the ensure and the clean-up run
their production code against the real schema; only the cluster is a fake.
"""

from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from shared.run_queue import UNIT_KIND_SESSION_TURN, claim_unit
from tests import test_stateless_end_resume_restore_real_postgres as end_resume
from tests import test_stateless_idle_release_real_postgres as idle

actor = idle.actor
database = idle.database
postgres_url = idle.postgres_url
metadata = idle.metadata


class Container(dict):
    """A declared container: the manifest's dictionary, read by attribute as the
    Kubernetes client gives it."""

    __getattr__ = dict.get


def evict(case):
    """The Pod is deleted from outside; its containers still run."""
    pod = case.cluster.objects["pod"]
    pod.spec.containers = [Container(item) for item in pod.spec.containers]
    pod.spec.node_name = "node-1"
    pod.metadata.deletion_timestamp = datetime.now(timezone.utc)
    assert pod.status.phase == "Running" and pod.metadata.finalizers


def end_containers(case):
    """The kubelet stopped the Pod's containers; the finalizer keeps the Pod."""
    pod = case.cluster.objects["pod"]
    pod.status.phase = "Failed"
    for status in pod.status.container_statuses:
        status.ready = False
        status.state = SimpleNamespace(
            waiting=None,
            running=None,
            terminated=SimpleNamespace(exit_code=137, reason="Error", started_at=None),
        )


def watch_volume_deletes(case, monkeypatch):
    deletes = []
    delete = case.cluster.delete_namespaced_persistent_volume_claim

    def recording(*, name, **kwargs):
        deletes.append(name)
        return delete(name=name, **kwargs)

    monkeypatch.setattr(
        case.cluster, "delete_namespaced_persistent_volume_claim", recording
    )
    return deletes


@pytest.mark.asyncio
async def test_a_message_written_while_the_pod_is_evicted_is_answered_in_a_new_pod(
    database, actor, monkeypatch
):
    case = await idle.idle_case(database, actor, monkeypatch, pvc_enabled=True)
    before = metadata(await database.get_thread(case.thread_id))
    volume = case.cluster.objects["pvc"]
    evict(case)
    volume_deletes = watch_volume_deletes(case, monkeypatch)

    # The message comes while the Pod stops. Its own ensure can do nothing yet.
    answer, scheduled = await idle.send(database, case, "are you still there?")
    assert answer["accepted"] is True and scheduled == [case.thread_id]
    await end_resume.ensure_passes(case, database, limit=1)
    async with database.acquire() as conn:
        claim = await claim_unit(
            conn,
            unit_kind=UNIT_KIND_SESSION_TURN,
            pod_name=idle.CLAIMANT_POD,
            affinity_grace_seconds=0.0,
        )
    assert claim is not None and str(claim.unit_id) == case.thread_id
    poll = idle.claimant_workspace_poll(database, case)

    # While its containers stop, nothing is touched and nobody gets the Pod.
    for _ in range(3):
        waiting = await poll()
        assert waiting["status"] == "creating" and waiting["pod_ip"] is None
    assert case.cluster.objects["pod"].metadata.uid == case.pod_uid
    assert case.pod_deletes == [] and case.cluster.pod_create_calls == 1

    end_containers(case)
    answers = []
    for _ in range(10):
        answers.append(await poll())
        if answers[-1]["status"] == "ready":
            break

    # The wait itself brought the workspace back; nobody wrote a second time.
    new_pod = case.cluster.objects["pod"].metadata.uid
    assert answers[-1]["status"] == "ready", [item["status"] for item in answers]
    assert new_pod != case.pod_uid
    assert answers[-1]["workspace_runtime_incarnation"] == new_pod
    assert answers[-1]["pod_ip"] == case.cluster.objects["pod"].status.pod_ip
    assert all(item["pod_ip"] is None for item in answers[:-1])
    assert case.cluster.pod_create_calls == 2
    assert set(case.pod_deletes) <= {case.pod_uid}
    # The volume is the Session's own, and no snapshot was unpacked over it.
    assert volume_deletes == []
    assert case.cluster.objects["pvc"] is volume
    after = metadata(await database.get_thread(case.thread_id))
    assert (
        after["_workspace_binding"]["backing_id"]
        == before["_workspace_binding"]["backing_id"]
    )
    case.suspension._extract_snapshot.assert_not_awaited()
