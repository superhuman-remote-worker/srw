"""A restore Pod the cluster definitely refused is recorded, and can be given back.

An asleep Session is woken by a message and the cluster refuses its restore
Pod with a 403 Status (a quota, an admission policy). The refusal is recorded
on the creation's Pod effect. Once the refusal's pause has passed and the
creation has been cancelled, the database gives the creation back: its
``attempted`` flag is reset, so a later pass may create again, and the
refusal is counted for the released Pod. Anything else (a create that may
have stored the Pod, a newer creation, a pause not over) is never given back.

Real PostgreSQL with the production schema; only Kubernetes, the snapshot
store and the SSH-bearing stages are fakes, as in
``test_stateless_idle_release_refused_restore_real_postgres``.
"""

import json
import logging
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from orchestrator.services.workspace_lifecycle import WorkspaceOwner
from tests import test_stateless_idle_release_real_postgres as idle
from tests import test_stateless_idle_release_refused_restore_real_postgres as asleep
from tests import test_stateless_refused_creation_end_real_postgres as refused
from tests import test_workspace_pull_failure_real_postgres as pull_fixtures

actor = idle.actor
database = idle.database
postgres_url = idle.postgres_url
metadata = idle.metadata
restore_pod_refused = asleep.restore_pod_refused


async def restore_reservations(database, thread_id):
    """The Session's restore creations, oldest first."""
    rows = await database.fetch(
        "SELECT * FROM managed_repository_workspace_creation_reservations "
        "WHERE owner_kind='thread' AND owner_id=$1::uuid "
        "AND scope='workspace_container' AND operation_kind='restore' "
        "ORDER BY reservation_generation",
        thread_id,
    )
    return [dict(row) for row in rows]


async def age_refusal(database, thread_id, seconds):
    """Move the latest restore creation's refusal ``seconds`` into the past."""
    await database.execute(
        "UPDATE managed_repository_workspace_creation_reservations "
        "SET external_effects = jsonb_set(external_effects, '{pod,refused,at}', "
        "to_jsonb(now() - make_interval(secs => $2))) "
        "WHERE id = (SELECT id FROM managed_repository_workspace_creation_reservations "
        "WHERE owner_kind='thread' AND owner_id=$1::uuid "
        "AND scope='workspace_container' AND operation_kind='restore' "
        "ORDER BY reservation_generation DESC LIMIT 1)",
        thread_id,
        float(seconds),
    )


def effects(reservation):
    return json.loads(reservation["external_effects"])


async def generation(database, case):
    return str((await database.get_thread(case.thread_id))["runtime_generation"])


async def released_pod_suspension(database, case):
    """S: the settled suspension of the released Pod A."""
    return dict(
        await database.fetchrow(
            "SELECT * FROM managed_repository_workspace_cleanup_intents "
            "WHERE owner_kind='thread' AND owner_id=$1::uuid "
            "AND scope='workspace_container' AND target_disposition='suspended' "
            "AND result_kind='settled' ORDER BY intent_generation DESC LIMIT 1",
            case.thread_id,
        )
    )


async def cancel(case):
    cancelled = await case.provisioner.request_workspace_creation_cancellation(
        WorkspaceOwner.session(case.thread_id),
        target_disposition="deleted",
        reclaim_shared_resources=False,
        snapshot_restore_required=True,
    )
    assert cancelled["reconciliation_outcome"] == "aborted"


async def set_workspace_key(database, case, key, value):
    await database.execute(
        "UPDATE threads SET metadata = jsonb_set(metadata, "
        "ARRAY['workspace_container', $2::text], $3::jsonb) WHERE id=$1::uuid",
        case.thread_id,
        key,
        json.dumps(value),
    )


def _status_error(code):
    exc = pull_fixtures.ApiException(status=code, reason="x")
    exc.body = json.dumps(
        {
            "kind": "Status",
            "apiVersion": "v1",
            "status": "Failure",
            "message": "not a refusal",
            "code": code,
        }
    ).encode()
    return exc


@pytest.mark.asyncio
async def test_a_definite_refusal_is_recorded_on_the_pod_effect(
    database, actor, monkeypatch
):
    case = await restore_pod_refused(database, actor, monkeypatch)

    (reservation,) = await restore_reservations(database, case.thread_id)
    recorded = effects(reservation)
    refusal = recorded["pod"]["refused"]
    assert refusal["status"] == 403
    assert refusal["reason"] == refused.REFUSAL
    assert refusal["at"]
    # The job terminal-cancel function refuses any other top-level key.
    assert set(recorded) <= {"pod", "pvc", "seed", "service"}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error",
    [
        lambda: pull_fixtures.ApiException(status=403, reason="Forbidden"),
        lambda: _status_error(409),
        lambda: _status_error(500),
        lambda: TimeoutError("no answer"),
    ],
    ids=["403-without-a-body", "409", "500", "timeout"],
)
async def test_a_refusal_without_a_status_body_records_nothing(
    database, actor, monkeypatch, error
):
    # restore_pod_refused raises whatever refused._refusal() returns.
    monkeypatch.setattr(refused, "_refusal", error)
    case = await restore_pod_refused(database, actor, monkeypatch)

    (reservation,) = await restore_reservations(database, case.thread_id)
    assert "refused" not in effects(reservation)["pod"]
    # Such a create may have stored the Pod: nothing names it refused, and
    # nothing gives it back.
    current = await generation(database, case)
    assert (
        await database.get_refused_stateless_restore_creation(
            case.thread_id, generation=current
        )
        is None
    )
    assert (
        await database.give_back_refused_stateless_restore_creation(
            case.thread_id, generation=current, reservation_id=str(reservation["id"])
        )
        is None
    )


PROVISIONER_LOGGER = "orchestrator.services.container_provisioner"


def creation_failure_levels(caplog, case):
    """The levels of the creation's failure line for this Session."""
    start = f"Failed to create workspace container for session {case.thread_id}: "
    return [
        record.levelno
        for record in caplog.records
        if record.name == PROVISIONER_LOGGER and record.getMessage().startswith(start)
    ]


@pytest.mark.asyncio
async def test_a_recorded_refusal_of_the_restore_pod_is_logged_at_info(
    database, actor, monkeypatch, caplog
):
    """Its give-back logs it later, with the cluster's reason."""
    with caplog.at_level(logging.INFO, logger=PROVISIONER_LOGGER):
        case = await restore_pod_refused(database, actor, monkeypatch)

    assert creation_failure_levels(caplog, case) == [logging.INFO]


@pytest.mark.asyncio
async def test_a_refusal_the_database_does_not_record_is_logged_as_an_error(
    database, actor, monkeypatch, caplog
):
    """A 403 whose refusal is not recorded (for example one that comes after
    the Pod is bound) is never given back, so nothing else logs its cause."""
    record = AsyncMock(return_value=False)
    monkeypatch.setattr(
        type(database), "record_refused_workspace_creation_pod_effect", record
    )

    with caplog.at_level(logging.INFO, logger=PROVISIONER_LOGGER):
        case = await restore_pod_refused(database, actor, monkeypatch)

    record.assert_awaited_once()
    assert creation_failure_levels(caplog, case) == [logging.ERROR]
    (reservation,) = await restore_reservations(database, case.thread_id)
    assert "refused" not in effects(reservation)["pod"]


@pytest.mark.asyncio
async def test_the_read_names_a_refused_restore_and_its_pause(
    database, actor, monkeypatch
):
    case = await restore_pod_refused(database, actor, monkeypatch)
    current = await generation(database, case)
    suspension = await released_pod_suspension(database, case)
    (reservation,) = await restore_reservations(database, case.thread_id)

    read = await database.get_refused_stateless_restore_creation(
        case.thread_id, generation=current
    )

    assert read == {
        "reservation_id": str(reservation["id"]),
        "settled": False,
        "status": 403,
        "reason": refused.REFUSAL,
        "refused_at": effects(reservation)["pod"]["refused"]["at"],
        "given_back": 0,
        "due": False,
        "replaces_uid": str(suspension["runtime_incarnation"]),
    }

    await age_refusal(database, case.thread_id, 16)
    aged = await database.get_refused_stateless_restore_creation(
        case.thread_id, generation=current
    )
    assert aged["due"] is True


@pytest.mark.asyncio
async def test_the_give_back_resets_the_attempt_and_counts_the_refusal(
    database, actor, monkeypatch
):
    case = await restore_pod_refused(database, actor, monkeypatch)
    current = await generation(database, case)
    suspension = await released_pod_suspension(database, case)
    released = str(suspension["runtime_incarnation"])
    await age_refusal(database, case.thread_id, 16)

    await cancel(case)

    read = await database.get_refused_stateless_restore_creation(
        case.thread_id, generation=current
    )
    assert read["settled"] is True
    assert read["due"] is True
    assert await database.give_back_refused_stateless_restore_creation(
        case.thread_id, generation=current, reservation_id=read["reservation_id"]
    ) == {"count": 1, "status": 403, "reason": refused.REFUSAL}

    workspace = metadata(await database.get_thread(case.thread_id))[
        "workspace_container"
    ]
    assert workspace["_runtime_creation"] == {
        "generation": current,
        "mode": "restore",
        "attempted": False,
        "replaces_uid": released,
    }
    assert workspace["restore_refusals"] == {
        "replaces_uid": released,
        "count": 1,
        "last_status": 403,
        "last_reason": refused.REFUSAL,
        "last_at": read["refused_at"],
    }
    assert workspace["status"] == "deleted"
    assert workspace["_snapshot_restore_required"] is True
    # The next creation computes its plan from the same predecessor as the
    # first: S, a Pod without a volume.
    predecessor = await database.get_stateless_thread_workspace_restore_predecessor(
        case.thread_id, generation=current
    )
    assert predecessor["id"] == suspension["id"]
    assert predecessor["pvc_uid"] is None
    # Given back once: the read no longer names it, and a second give-back
    # changes nothing.
    assert (
        await database.get_refused_stateless_restore_creation(
            case.thread_id, generation=current
        )
        is None
    )
    after = await database.get_thread(case.thread_id)
    assert (
        await database.give_back_refused_stateless_restore_creation(
            case.thread_id, generation=current, reservation_id=read["reservation_id"]
        )
        is None
    )
    assert await database.get_thread(case.thread_id) == after


async def _still_unsettled(database, case, arguments):
    await age_refusal(database, case.thread_id, 16)


async def _not_yet_due(database, case, arguments):
    await cancel(case)


async def _another_generation(database, case, arguments):
    await age_refusal(database, case.thread_id, 16)
    await cancel(case)
    arguments["generation"] = str(uuid4())


async def _another_reservation(database, case, arguments):
    await age_refusal(database, case.thread_id, 16)
    await cancel(case)
    arguments["reservation_id"] = str(uuid4())


async def _aborted_without_a_refusal(database, case, arguments):
    await database.execute(
        "UPDATE managed_repository_workspace_creation_reservations "
        "SET external_effects = external_effects #- '{pod,refused}' "
        "WHERE id=$1::uuid",
        arguments["reservation_id"],
    )
    await cancel(case)


async def _attempted_already_false(database, case, arguments):
    await age_refusal(database, case.thread_id, 16)
    await cancel(case)
    await database.execute(
        "UPDATE threads SET metadata = jsonb_set(metadata, "
        "'{workspace_container,_runtime_creation,attempted}', 'false'::jsonb) "
        "WHERE id=$1::uuid",
        case.thread_id,
    )


async def _a_newer_reservation(database, case, arguments):
    await age_refusal(database, case.thread_id, 16)
    await cancel(case)
    assert await database.reserve_managed_repository_workspace_creation(
        case.thread_id,
        owner_kind="thread",
        scope="workspace_container",
        claimant="test-newer-restore",
        operation_kind="restore",
        desired_manifest_digest="0" * 64,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "spoil",
    [
        _still_unsettled,
        _not_yet_due,
        _another_generation,
        _another_reservation,
        _aborted_without_a_refusal,
        _attempted_already_false,
        _a_newer_reservation,
    ],
    ids=[
        "still-unsettled",
        "not-yet-due",
        "another-generation",
        "another-reservation",
        "aborted-without-a-refusal",
        "attempted-already-false",
        "a-newer-reservation",
    ],
)
async def test_the_give_back_refuses_what_it_must_not_give_back(
    database, actor, monkeypatch, spoil
):
    case = await restore_pod_refused(database, actor, monkeypatch)
    (reservation,) = await restore_reservations(database, case.thread_id)
    arguments = {
        "generation": await generation(database, case),
        "reservation_id": str(reservation["id"]),
    }
    await spoil(database, case, arguments)
    before = await database.get_thread(case.thread_id)

    assert (
        await database.give_back_refused_stateless_restore_creation(
            case.thread_id, **arguments
        )
        is None
    )

    assert await database.get_thread(case.thread_id) == before


@pytest.mark.asyncio
async def test_a_refused_plain_create_is_not_a_refused_restore(
    database, actor, monkeypatch
):
    """A refused create keeps the refused-create path; it is never given back."""
    case = await refused.refused_attempt(database, actor, monkeypatch)
    current = await generation(database, case)
    assert effects(case.creation)["pod"]["refused"]["status"] == 403

    assert (
        await database.get_refused_stateless_restore_creation(
            case.thread_id, generation=current
        )
        is None
    )
    before = await database.get_thread(case.thread_id)
    assert (
        await database.give_back_refused_stateless_restore_creation(
            case.thread_id,
            generation=current,
            reservation_id=str(case.creation["id"]),
        )
        is None
    )
    assert await database.get_thread(case.thread_id) == before


@pytest.mark.asyncio
async def test_a_refusal_count_of_another_released_pod_starts_again(
    database, actor, monkeypatch
):
    case = await restore_pod_refused(database, actor, monkeypatch)
    current = await generation(database, case)
    released = str(
        (await released_pod_suspension(database, case))["runtime_incarnation"]
    )
    await age_refusal(database, case.thread_id, 16)
    await set_workspace_key(
        database,
        case,
        "restore_refusals",
        {
            "replaces_uid": str(uuid4()),
            "count": 4,
            "last_status": 403,
            "last_reason": refused.REFUSAL,
            "last_at": "2026-12-01T00:00:00+00:00",
        },
    )

    read = await database.get_refused_stateless_restore_creation(
        case.thread_id, generation=current
    )
    assert read["given_back"] == 0
    assert read["due"] is True

    # The same count for this released Pod is its own: four give-backs mean a
    # pause of 240 s, so a refusal 16 s old is not due.
    await set_workspace_key(
        database,
        case,
        "restore_refusals",
        {
            "replaces_uid": released,
            "count": 4,
            "last_status": 403,
            "last_reason": refused.REFUSAL,
            "last_at": "2026-12-01T00:00:00+00:00",
        },
    )
    read = await database.get_refused_stateless_restore_creation(
        case.thread_id, generation=current
    )
    assert read["given_back"] == 4
    assert read["due"] is False
