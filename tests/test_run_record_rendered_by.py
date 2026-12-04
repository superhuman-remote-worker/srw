"""Run record WP5: an SRW execution snapshot names the orchestrator that rendered it.

The annotation ``srw.io/rendered-by`` sits in the document's ``metadata``,
outside ``spec``: the snapshot's ``revision`` does not move, and a session
settings update whose content is unchanged publishes no new generation when
only the rendering orchestrator differs.
"""

from __future__ import annotations

from copy import deepcopy
import json
from unittest.mock import AsyncMock

from fastapi import HTTPException
import pytest

from orchestrator.services import manifest_execution_snapshot as snapshots
from orchestrator.services import orchestrator_identity
from orchestrator.services.manifest_execution_snapshot import read_execution
from orchestrator.services.manifest_session_delivery import capture_session_delivery
from orchestrator.services.manifest_store import (
    RENDERED_BY_ANNOTATION,
    ManifestStore,
    without_rendered_by,
)
from shared.manifests import validate_documents
from shared.manifests.resolution import content_revision
from tests import test_manifest_execution_snapshot as snapshot_tests
from tests import test_manifest_native_full_schema as full_schema
from tests import test_manifest_session_delivery as session_delivery

actor = full_schema.actor
database = full_schema.database
postgres_url = full_schema.postgres_url

USER = snapshot_tests.USER
WORK = snapshot_tests.WORK

BUILD_A = {
    "release": "0.5.0",
    "revision": "f214aba37",
    "image_id": (
        "ghcr.io/superhuman-remote-worker/srw-orchestrator@sha256:" + "a1" * 32
    ),
    "digest": "sha256:" + "a1" * 32,
    "pullable": True,
    "registry_scope": "remote",
    "reason": None,
}
BUILD_B = {
    **BUILD_A,
    "release": "0.5.1",
    "revision": "6775843e3",
    "image_id": (
        "ghcr.io/superhuman-remote-worker/srw-orchestrator@sha256:" + "b2" * 32
    ),
    "digest": "sha256:" + "b2" * 32,
}


@pytest.fixture
def rendered_by(monkeypatch):
    """The orchestrator identity capture reads; a test switches builds."""
    current = {"value": BUILD_A}
    monkeypatch.setattr(
        orchestrator_identity,
        "current_orchestrator_identity",
        lambda: deepcopy(current["value"]),
    )
    return current


def annotation(document: dict) -> dict:
    return json.loads(document["metadata"]["annotations"][RENDERED_BY_ANNOTATION])


def render(work_kind: str = "Session", *, model: str = "first") -> dict:
    """A snapshot as SRW renders it (``document`` is a copy of ``resolved``)."""
    blob = {"agent": {"llm": {"model": model}, "workspace": {"backend": "none"}}}
    return snapshots.rendered_srw_snapshot(
        blob,
        deepcopy(blob["agent"]),
        work_kind=work_kind,
        work_id=WORK,
        owner_id=USER,
        project_ids=[],
        config_name="session_base" if work_kind == "Session" else "worker_base",
        description="Run record",
        datasource_ids=[],
        policy_revisions={},
        image="test.invalid/srw:installed",
        dependencies=[],
    )


async def capture(db, connection, work_kind, manifest, **kwargs):
    return await snapshots.capture_execution(
        db,
        connection,
        work_kind=work_kind,
        work_id=WORK,
        owner_id=USER,
        project_ids=[],
        execution_manifest=manifest,
        **kwargs,
    )


@pytest.mark.asyncio
async def test_rendered_by_is_an_annotation_outside_spec_and_moves_no_revision(
    monkeypatch, rendered_by
):
    connection = snapshot_tests.Connection()
    db = snapshot_tests.database(connection)
    rendered = render("Job")
    monkeypatch.setattr(
        snapshots, "prepare_srw_snapshot", AsyncMock(return_value=deepcopy(rendered))
    )
    async with connection.transaction():
        saved = await snapshots.capture_execution(
            db,
            connection,
            work_kind="Job",
            work_id=WORK,
            owner_id=USER,
            project_ids=[],
            config_name="worker_base",
            expert_id=None,
            config_override={},
            description="Run record",
            datasource_ids=[],
            policy_revisions={},
        )

    for key in ("document", "resolved"):
        assert annotation(saved[key]) == BUILD_A
        assert saved[key]["spec"] == rendered[key]["spec"]
        assert without_rendered_by(saved[key]) == rendered[key]
    assert saved["document"] == saved["resolved"]
    assert saved["revision"] == rendered["revision"]
    assert saved["revision"] == content_revision(saved["resolved"]["spec"])
    # Annotations are a string map: the value is compact JSON with sorted keys.
    assert saved["resolved"]["metadata"]["annotations"][RENDERED_BY_ANNOTATION] == (
        json.dumps(BUILD_A, sort_keys=True, separators=(",", ":"))
    )
    validate_documents([deepcopy(saved["document"])])
    # The revision ledger, where a session's generations are read, has it too.
    (_, generation, document, resolved, _, revision) = connection.revisions[0]
    assert generation == 1 and revision == saved["revision"]
    assert annotation(json.loads(document)) == annotation(json.loads(resolved))
    assert annotation(json.loads(resolved)) == BUILD_A


@pytest.mark.asyncio
async def test_a_session_update_that_only_changes_the_renderer_publishes_nothing(
    rendered_by,
):
    connection = snapshot_tests.Connection()
    db = snapshot_tests.database(connection)
    async with connection.transaction():
        first = await capture(db, connection, "Session", render())
        assert first["generation"] == 1

        rendered_by["value"] = BUILD_B
        same = await capture(
            db,
            connection,
            "Session",
            {**render(), "expected_generation": 1},
            replace_session=True,
        )
        assert same["generation"] == 1
        assert annotation(same["resolved"]) == BUILD_A
        assert len(connection.revisions) == 1

        changed = await capture(
            db,
            connection,
            "Session",
            {**render(model="second"), "expected_generation": 1},
            replace_session=True,
        )
    assert changed["generation"] == 2
    assert annotation(changed["document"]) == annotation(changed["resolved"]) == BUILD_B
    assert changed["revision"] == content_revision(changed["resolved"]["spec"])
    assert len(connection.revisions) == 2
    assert annotation(json.loads(connection.revisions[0][3])) == BUILD_A
    assert annotation(json.loads(connection.revisions[1][3])) == BUILD_B


@pytest.mark.asyncio
async def test_a_replayed_admission_rendered_elsewhere_is_the_same_admission(
    rendered_by,
):
    connection = snapshot_tests.Connection()
    db = snapshot_tests.database(connection)
    async with connection.transaction():
        first = await capture(db, connection, "Job", render("Job"))
        rendered_by["value"] = BUILD_B
        replay = await capture(db, connection, "Job", render("Job"))
        assert replay == first
        assert annotation(replay["resolved"]) == BUILD_A
        with pytest.raises(HTTPException) as conflict:
            await capture(db, connection, "Job", render("Job", model="second"))
        assert conflict.value.status_code == 409
    assert len(connection.revisions) == 1


@pytest.mark.asyncio
async def test_a_job_manifest_keeps_the_document_its_author_wrote(rendered_by):
    connection = snapshot_tests.Connection()
    db = snapshot_tests.database(connection)
    authored = snapshot_tests.native_document({})
    rendered = render("Job")
    manifest = {
        "document": deepcopy(authored),
        "resolved": rendered["resolved"],
        "revision": rendered["revision"],
        "dependencies": [],
        "harness_adapter": "srw/v1",
    }
    async with connection.transaction():
        saved = await capture(db, connection, "Job", manifest)
    assert saved["document"] == authored
    assert annotation(saved["resolved"]) == BUILD_A
    assert saved["revision"] == content_revision(saved["resolved"]["spec"])


@pytest.mark.asyncio
async def test_a_native_execution_is_not_stamped(rendered_by):
    connection = snapshot_tests.Connection()
    db = snapshot_tests.database(connection)
    async with connection.transaction():
        saved = await capture(db, connection, "Job", snapshot_tests.prepared({}))
    assert RENDERED_BY_ANNOTATION not in json.dumps(saved, default=str)


def test_without_rendered_by_leaves_other_documents_alone():
    rendered = render()
    assert without_rendered_by(rendered["resolved"]) is rendered["resolved"]
    assert without_rendered_by(None) is None
    stamped = snapshots.stamp_rendered_by(deepcopy(rendered), BUILD_A)
    assert without_rendered_by(stamped["resolved"]) == rendered["resolved"]
    # The stamped document itself is not changed by the comparison.
    assert annotation(stamped["resolved"]) == BUILD_A


# ---------------------------------------------------------------------------
# Real PostgreSQL: the session paths that publish generations
# ---------------------------------------------------------------------------


async def _revision_annotations(db, execution_id) -> list[tuple[int, dict, bool]]:
    rows = await db.fetch(
        "SELECT generation, document, resolved, revision "
        "FROM srw_execution_spec_revisions WHERE execution_id=$1 ORDER BY generation",
        execution_id,
    )
    result = []
    for row in rows:
        document = json.loads(row["document"])
        resolved = json.loads(row["resolved"])
        assert annotation(document) == annotation(resolved)
        result.append(
            (
                row["generation"],
                annotation(resolved),
                row["revision"] == content_revision(resolved["spec"]),
            )
        )
    return result


@pytest.mark.asyncio
async def test_session_settings_save_publishes_a_generation_only_on_change(
    database, actor, rendered_by
):
    thread_id = await database.create_thread(
        user_id=str(actor["id"]),
        authority_user_id=str(actor["id"]),
        initial_metadata={
            "config_override": {
                "llm": {"model": "gpt-4o", "temperature": 0.2},
                "workspace": {"backend": "none"},
            }
        },
    )
    first = await read_execution(database, "Session", thread_id)
    assert first["generation"] == 1
    assert annotation(first["document"]) == annotation(first["resolved"]) == BUILD_A

    async def save(config_override):
        async with database.thread_configuration_transaction(thread_id) as conn:
            return await database.refresh_session_execution(
                thread_id, conn=conn, config_override=config_override
            )

    # Same build, same content: nothing to publish.
    assert (await save({}))["generation"] == 1
    # Another build renders the same content: still nothing.
    rendered_by["value"] = BUILD_B
    same = await save({})
    assert same["generation"] == 1
    assert annotation(same["resolved"]) == BUILD_A
    assert await _revision_annotations(database, first["id"]) == [(1, BUILD_A, True)]

    changed = await save({"llm": {"temperature": 0.7}})
    assert changed["generation"] == 2
    current = await read_execution(database, "Session", thread_id)
    assert annotation(current["resolved"]) == BUILD_B
    assert await _revision_annotations(database, first["id"]) == [
        (1, BUILD_A, True),
        (2, BUILD_B, True),
    ]


@pytest.mark.asyncio
async def test_first_attach_of_a_historical_session_names_its_renderer(
    database, actor, rendered_by
):
    thread = await session_delivery.historical_session(database, actor)
    blob, candidate = session_delivery.prepared(thread)
    async with database.thread_datasource_lock(str(thread["id"])):
        await capture_session_delivery(
            database,
            thread,
            deepcopy(blob),
            {"_manifest_snapshot": candidate},
            project_ids=[],
        )
    snapshot = await ManifestStore(database).execution("Session", str(thread["id"]))
    assert annotation(snapshot["document"]) == annotation(snapshot["resolved"])
    assert annotation(snapshot["resolved"]) == BUILD_A
    assert snapshot["revision"] == content_revision(snapshot["resolved"]["spec"])
    assert await _revision_annotations(database, snapshot["id"]) == [(1, BUILD_A, True)]
