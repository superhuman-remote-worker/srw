"""A Session whose restore Pod the cluster refused can at least be deleted.

An asleep Session is woken by a message; its restore arms a one-shot Pod
creation, and the cluster refuses that create (an admission policy or a
quota answering 403). An attempted creation only adopts, never creates
again, so the workspace record stays ``deleted`` with the restore marker and
the creation armed. A permanent Delete gives the snapshot up, so it must get
such a Session out; a soft End stays refused as before.

The protocol, the restore and the database run their production code; only
Kubernetes, the snapshot store and the SSH-bearing stages are fakes, as in
``test_stateless_idle_release_real_postgres``.
"""

import pytest
from fastapi import HTTPException

from tests import test_stateless_end_resume_restore_real_postgres as end_resume
from tests import test_stateless_idle_release_protocol_real_postgres as idle_protocol
from tests import test_stateless_idle_release_real_postgres as idle
from tests import test_stateless_refused_creation_end_real_postgres as refused

actor = idle.actor
database = idle.database
postgres_url = idle.postgres_url
metadata = idle.metadata


async def restore_pod_refused(database, actor, monkeypatch):
    """Asleep, woken by a message, and the restore's Pod create refused."""
    case = await idle.asleep_session(database, actor, monkeypatch)
    idle.restored_pods_have_their_own_host_key(monkeypatch)
    await idle.admit(database, case)

    def refuse(*, body, **_):
        case.cluster.pod_create_calls += 1
        raise refused._refusal()

    monkeypatch.setattr(case.cluster, "create_namespaced_pod", refuse)
    creates = case.cluster.pod_create_calls
    await end_resume.ensure_passes(case, database, limit=3)
    # One create, refused; an attempted creation is never made again.
    assert case.cluster.pod_create_calls == creates + 1
    assert "pod" not in case.cluster.objects
    thread = await database.get_thread(case.thread_id)
    assert thread["status"] == "created"
    workspace = metadata(thread)["workspace_container"]
    assert workspace["status"] == "deleted"
    assert workspace["_snapshot_restore_required"] is True
    assert workspace["_runtime_creation"]["mode"] == "restore"
    case.suspension._extract_snapshot.assert_not_awaited()
    return case


@pytest.mark.asyncio
@pytest.mark.xfail(
    strict=True,
    raises=HTTPException,
    reason=(
        "Ruling V64 stop: the refused-creation retirement does not accept a "
        "restore. PostgresDB.get_stateless_unpublished_creation_candidate needs "
        "the previous creation's PVC (a Resumed Session on a volume; a released "
        "Session has a k8s-pod: backing and no PVC), and "
        "_unpublished_creation_retirement_is_current_on_conn refuses a record "
        "with _snapshot_restore_required true; admitting the capture in "
        "thread_retirement.py alone still answers 503"
    ),
)
async def test_a_forced_permanent_delete_gets_a_session_out_whose_restore_pod_was_refused(
    database, actor, monkeypatch
):
    case = await restore_pod_refused(database, actor, monkeypatch)
    idle_protocol.with_deletable_snapshots(case)
    creates = case.cluster.pod_create_calls

    assert await idle.end_or_delete(database, case, permanent=True, force=True) == {
        "status": "deleted"
    }

    assert await database.get_thread(case.thread_id) is None
    # The Delete gave the snapshot up: no restore was tried again, and the
    # Session's snapshot was deleted with it.
    assert case.cluster.pod_create_calls == creates
    case.suspension._extract_snapshot.assert_not_awaited()
    case.dependencies.snapshot_service.delete_snapshot.assert_awaited_once()


@pytest.mark.asyncio
async def test_a_soft_end_of_a_session_whose_restore_pod_was_refused_is_refused_as_before(
    database, actor, monkeypatch
):
    case = await restore_pod_refused(database, actor, monkeypatch)

    with pytest.raises(HTTPException) as refused_end:
        await idle.end_or_delete(database, case, permanent=False, force=True)

    assert refused_end.value.status_code == 503
    thread = await database.get_thread(case.thread_id)
    assert thread["status"] != "ended"
    assert "_stateless_workspace_retirement_pending" not in metadata(thread)
