"""0587: a stateless Session whose workspace an idle release put to sleep can
reach its terminal status.

The Session's projection is ``suspended`` with the restore marker, a settled
``suspended`` cleanup and a process-zero receipt for its Pod. Becoming
``ended`` admits the terminal intent for that Pod and projects the workspace
``deleted`` with the same UID; the restore marker stays, only the release
time goes. Every other shape is rewritten or refused exactly as before.

The asleep Session is built with the production release (Task 3's fixtures);
the shapes it never leaves are fixture writes with the triggers off.
"""

from uuid import UUID, uuid4

import asyncpg
import pytest

from tests import test_stateless_idle_release_protocol_real_postgres as idle_protocol
from tests import test_stateless_idle_release_real_postgres as release
from tests.test_non_pinned_workspace_lifecycle_real_postgres import _execute_pre_0195

actor = release.actor
database = release.database
postgres_url = release.postgres_url
metadata = release.metadata

# The terminal transition, as a status writer sends it.
END = "UPDATE threads SET status='ended' WHERE id=$1::uuid"


async def asleep_session(database, actor, monkeypatch):
    case = await release.idle_case(database, actor, monkeypatch)
    assert await case.service.release_session(case.thread_id) == release.ReleaseOutcome(
        "released", "ok"
    )
    return case


async def workspace(database, case):
    return metadata(await database.get_thread(case.thread_id))["workspace_container"]


async def cleanups(database, case, runtime):
    return [
        dict(row)
        for row in await database.fetch(
            "SELECT * FROM managed_repository_workspace_cleanup_intents "
            "WHERE owner_kind='thread' AND owner_id=$1::uuid "
            "AND scope='workspace_container' AND runtime_incarnation=$2::uuid "
            "ORDER BY intent_generation",
            case.thread_id,
            runtime,
        )
    ]


async def without_triggers(database, sql, *args):
    async with database.acquire() as conn:
        await _execute_pre_0195(conn, sql, *args)


async def refusal(database, case, sql):
    """The constraint that refuses ``sql``; the rows stay as they were."""
    before = await idle_protocol.rows(database, case)
    with pytest.raises(asyncpg.CheckViolationError) as refused:
        await database.execute(sql, case.thread_id)
    assert await idle_protocol.rows(database, case) == before
    return refused.value.constraint_name


def asleep_then_deleted(asleep):
    return {
        **{key: value for key, value in asleep.items() if key != "suspended_at"},
        "status": "deleted",
    }


@pytest.mark.asyncio
async def test_an_asleep_session_ends_with_its_workspace_deleted_for_the_same_pod(
    database, actor, monkeypatch
):
    case = await asleep_session(database, actor, monkeypatch)
    asleep = await workspace(database, case)
    assert asleep["status"] == "suspended" and asleep["suspended_at"]

    await database.execute(END, case.thread_id)

    ended = await database.get_thread(case.thread_id)
    assert ended["status"] == "ended"
    # The same Pod, the restore marker kept: only the status and the release
    # time change.
    assert metadata(ended)["workspace_container"] == asleep_then_deleted(asleep)
    assert metadata(ended)["workspace_container"]["_snapshot_restore_required"] is True
    suspension, terminal = await cleanups(database, case, case.pod_uid)
    assert (suspension["target_disposition"], suspension["result_kind"]) == (
        "suspended",
        "settled",
    )
    # The terminal intent is admitted as for any End: preserve, not settled.
    assert terminal["target_disposition"] == "deleted"
    assert terminal["resource_policy"] == "preserve"
    assert terminal["reclaim_shared_resources"] is False
    assert terminal["settled_at"] is None
    assert str(terminal["pod_uid"]) == case.pod_uid


@pytest.mark.asyncio
async def test_a_delete_of_an_asleep_session_admits_its_terminal_reclaim(
    database, actor, monkeypatch
):
    case = await asleep_session(database, actor, monkeypatch)
    asleep = await workspace(database, case)

    closure = await database.begin_stateless_thread_workspace_retirement(
        case.thread_id, force=True, permanent=True
    )

    assert closure["state"] == "closed" and closure["permanent"] is True
    assert await workspace(database, case) == asleep_then_deleted(asleep)
    terminal = (await cleanups(database, case, case.pod_uid))[-1]
    assert terminal["target_disposition"] == "deleted"
    assert terminal["resource_policy"] == "terminal_reclaim"
    assert terminal["reclaim_shared_resources"] is True
    assert terminal["settled_at"] is None


@pytest.mark.asyncio
async def test_a_workspace_suspended_without_the_restore_marker_is_not_exempt(
    database, actor, monkeypatch
):
    """Only an idle release writes the marker on a thread; without it the
    terminal transition is refused as before."""
    case = await release.idle_case(database, actor, monkeypatch)
    token = (await idle_protocol.begin_idle(database, case))["terminal_token"]
    await idle_protocol.stop_processes(database, case, token)
    assert await idle_protocol.settle_asleep(case, snapshot_restore_required=False)
    asleep = await workspace(database, case)
    assert asleep["status"] == "suspended"
    assert asleep["_snapshot_restore_required"] is False

    assert (
        await refusal(database, case, END)
        == "managed_repository_retired_workspace_runtime_reactivation"
    )


@pytest.mark.asyncio
async def test_an_asleep_workspace_without_its_receipt_is_retired_as_before(
    database, actor, monkeypatch
):
    case = await asleep_session(database, actor, monkeypatch)
    await without_triggers(
        database,
        "DELETE FROM managed_repository_process_zero_receipts "
        "WHERE owner_kind='thread' AND owner_id=$1::uuid",
        case.thread_id,
    )

    await database.execute(END, case.thread_id)

    ended = await workspace(database, case)
    assert ended["status"] == "retiring_process_zero"
    assert ended["_runtime_incarnation"] == case.pod_uid


@pytest.mark.asyncio
async def test_an_asleep_workspace_without_a_settled_suspension_is_retired_as_before(
    database, actor, monkeypatch
):
    case = await asleep_session(database, actor, monkeypatch)
    await without_triggers(
        database,
        "DELETE FROM managed_repository_workspace_cleanup_intents "
        "WHERE owner_kind='thread' AND owner_id=$1::uuid "
        "AND target_disposition='suspended'",
        case.thread_id,
    )

    await database.execute(END, case.thread_id)

    ended = await workspace(database, case)
    assert ended["status"] == "retiring_process_zero"
    assert ended["_runtime_incarnation"] == case.pod_uid


@pytest.mark.asyncio
async def test_an_asleep_workspace_that_names_another_pod_is_retired_as_before(
    database, actor, monkeypatch
):
    """The receipt and the settled suspension are the released Pod's; the
    projection names another Pod, which has neither."""
    case = await asleep_session(database, actor, monkeypatch)
    other = str(uuid4())
    await without_triggers(
        database,
        "UPDATE threads SET metadata = jsonb_set(metadata, "
        "'{workspace_container,_runtime_incarnation}', to_jsonb($2::text)) "
        "WHERE id=$1::uuid",
        case.thread_id,
        other,
    )

    await database.execute(END, case.thread_id)

    ended = await workspace(database, case)
    assert ended["status"] == "retiring_process_zero"
    assert ended["_runtime_incarnation"] == other
    assert [
        str(row["runtime_incarnation"])
        for row in await cleanups(database, case, case.pod_uid)
    ] == [case.pod_uid]
    assert UUID(str((await cleanups(database, case, other))[0]["pod_uid"])) == UUID(
        other
    )


@pytest.mark.asyncio
async def test_an_asleep_session_that_does_not_end_keeps_its_workspace_asleep(
    database, actor, monkeypatch
):
    case = await asleep_session(database, actor, monkeypatch)

    assert (
        await refusal(
            database,
            case,
            "UPDATE threads SET metadata=jsonb_set(metadata "
            "#- '{workspace_container,suspended_at}', "
            "'{workspace_container,status}', '\"deleted\"') WHERE id=$1::uuid",
        )
        == "managed_repository_retired_workspace_runtime_reactivation"
    )


@pytest.mark.asyncio
async def test_an_asleep_session_whose_status_changes_otherwise_keeps_its_workspace_asleep(
    database, actor, monkeypatch
):
    """A status change that is not `ended` (a message wakes the Session:
    `suspended` -> `created`, by the production wake) does not get the
    projection: the workspace stays asleep for its Pod and no terminal intent
    is admitted."""
    case = await asleep_session(database, actor, monkeypatch)
    asleep = await workspace(database, case)
    before = await cleanups(database, case, case.pod_uid)

    await release.admit(database, case)

    assert (await database.get_thread(case.thread_id))["status"] == "created"
    assert await workspace(database, case) == asleep
    assert await cleanups(database, case, case.pod_uid) == before


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("change", "constraint"),
    [
        # The restore marker dropped in the same write: the projection is not
        # the asleep shape any more, and is retired as before.
        (
            "#- '{workspace_container,_snapshot_restore_required}'",
            "managed_repository_retired_workspace_runtime_reactivation",
        ),
        # Another field of the authority envelope changed in the same write:
        # the move is not exactly `status: deleted`, so the guard's other
        # checks refuse it while End's terminal intent is open.
        (
            "|| jsonb_build_object('workspace_container', "
            "(metadata->'workspace_container') || "
            '\'{"_creation_claim_token": "999"}\')',
            "managed_repository_workspace_cleanup_in_progress",
        ),
    ],
    ids=["drops_the_restore_marker", "changes_the_claim_token"],
)
async def test_the_terminal_move_of_an_asleep_workspace_changes_nothing_else(
    database, actor, monkeypatch, change, constraint
):
    case = await asleep_session(database, actor, monkeypatch)

    assert (
        await refusal(
            database,
            case,
            f"UPDATE threads SET status='ended', metadata = metadata {change} "
            "WHERE id=$1::uuid",
        )
        == constraint
    )
