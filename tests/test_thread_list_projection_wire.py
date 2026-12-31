"""The Sessions list returns the same owner lifecycle projection as detail."""

from __future__ import annotations

import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

from fastapi.testclient import TestClient

from orchestrator.routers import thread_admission as admission_router
from orchestrator.services.thread_projection import redact_thread_metadata

from ._mounted_router import mount_router
from .test_stateless_idle_release_projection import (
    END_RECORD_CASES,
    END_RECORD_IDENTITIES,
    END_RECORD_KEYS,
    POD_UID,
    WORKSPACE_IDENTITIES,
    WORKSPACE_IDENTITY_CASES,
    WORKSPACE_IDENTITY_KEYS,
    _mounted_cloud_folders,
)


THREAD_ID = "11111111-2222-4333-8444-555555555555"


def _page(rows: list[dict]) -> dict:
    return {"threads": rows, "next_cursor": None}


def _client(rows: list[dict], monkeypatch) -> TestClient:
    store = SimpleNamespace(
        list_threads=AsyncMock(return_value=_page(rows)),
        container_workspace_creation_views=AsyncMock(return_value={}),
    )
    dependencies = SimpleNamespace(
        store=store,
        require_approved_user=AsyncMock(return_value={"id": "owner-1"}),
        resolve_cloud_session_url=lambda _thread: None,
        redact_thread_metadata=redact_thread_metadata,
    )
    monkeypatch.setattr(
        admission_router, "read_vm_idle_states", AsyncMock(return_value={})
    )
    app = mount_router(
        admission_router.router,
        factories={"thread_admission_dependencies_factory": lambda: dependencies},
    )
    return TestClient(app)


def test_list_publishes_no_end_records(monkeypatch) -> None:
    rows = [
        {**case.values[0](), "id": f"{index + 1:08d}-2222-4333-8444-555555555555"}
        for index, case in enumerate(END_RECORD_CASES)
    ]

    response = _client(rows, monkeypatch).get("/api/persistent/threads")

    assert response.status_code == 200
    for key in END_RECORD_KEYS:
        assert key not in response.text
    for identity in END_RECORD_IDENTITIES:
        assert identity not in response.text
    assert [
        (
            thread["runtime_retirement_pending"],
            thread["retirement_disposition"],
            thread["retirement_permanent"],
        )
        for thread in response.json()["threads"]
    ] == [case.values[1] for case in END_RECORD_CASES]


def test_list_publishes_no_ide_record_claim_record_or_pod_address(monkeypatch) -> None:
    rows = [
        {**case.values[0](), "id": f"{index + 1:08d}-2222-4333-8444-555555555555"}
        for index, case in enumerate(WORKSPACE_IDENTITY_CASES)
    ]

    response = _client(rows, monkeypatch).get("/api/persistent/threads")

    assert response.status_code == 200
    for key in WORKSPACE_IDENTITY_KEYS:
        assert key not in response.text
    for identity in WORKSPACE_IDENTITIES:
        assert identity not in response.text
    assert [
        (
            (
                thread["runtime_retirement_pending"],
                thread["retirement_disposition"],
                thread["retirement_permanent"],
            ),
            thread["container_lifecycle"],
        )
        for thread in response.json()["threads"]
    ] == [(case.values[1], case.values[2]) for case in WORKSPACE_IDENTITY_CASES]


def test_list_names_no_pod_uid_in_the_mount_records(monkeypatch) -> None:
    row = _mounted_cloud_folders()

    response = _client([row], monkeypatch).get("/api/persistent/threads")

    assert response.status_code == 200
    assert POD_UID not in response.text
    # The Cockpit still reads each folder's state from the record.
    (thread,) = response.json()["threads"]
    assert (
        thread["metadata"]["cloud_mount_status"]["mounts"]
        == json.loads(row["metadata"])["cloud_mount_status"]["mounts"]
    )


def test_list_projects_settled_permanent_cleanup_without_failing_other_rows(
    monkeypatch,
) -> None:
    owner = {
        "id": THREAD_ID,
        "status": "ended",
        "execution_lane": "stateless",
        "metadata": json.dumps(
            {
                "_stateless_workspace_retirement_settled": {
                    "terminal_token": 2,
                    "cleanup_complete": True,
                    "permanent": True,
                    "snapshot_restore_required": False,
                    "runtime_incarnation": "6a5b7eb8-ba34-4179-884d-7da1bee7bcc8",
                    "backing_id": None,
                }
            }
        ),
    }
    malformed = {
        "id": "22222222-3333-4444-8555-666666666666",
        "status": "ended",
        "execution_lane": "stateless",
        "metadata": json.dumps(
            {"_stateless_workspace_retirement_settled": {"permanent": True}}
        ),
    }
    store = SimpleNamespace(
        list_threads=AsyncMock(return_value=_page([owner, malformed])),
        container_workspace_creation_views=AsyncMock(return_value={}),
    )
    dependencies = SimpleNamespace(
        store=store,
        require_approved_user=AsyncMock(return_value={"id": "owner-1"}),
        resolve_cloud_session_url=lambda _thread: None,
        redact_thread_metadata=redact_thread_metadata,
    )
    monkeypatch.setattr(
        admission_router, "read_vm_idle_states", AsyncMock(return_value={})
    )
    app = mount_router(
        admission_router.router,
        factories={"thread_admission_dependencies_factory": lambda: dependencies},
    )

    response = TestClient(app).get("/api/persistent/threads")

    assert response.status_code == 200
    projected, refused = response.json()["threads"]
    assert projected["runtime_retirement_pending"] is True
    assert projected["retirement_disposition"] == "ended"
    assert projected["retirement_permanent"] is True
    assert refused["runtime_retirement_pending"] is False
    assert refused["retirement_permanent"] is False
    assert "_stateless_workspace_retirement_settled" not in response.text
    assert "6a5b7eb8-ba34-4179-884d-7da1bee7bcc8" not in response.text
    store.list_threads.assert_awaited_once_with(
        user_id="owner-1",
        project_id=None,
        status=None,
        include_other_users=False,
        token_project_id=None,
        limit=50,
        cursor=None,
    )


def test_list_carries_the_container_lifecycle_of_each_session(monkeypatch) -> None:
    asleep = {
        "id": THREAD_ID,
        "status": "suspended",
        "execution_lane": "stateless",
        "metadata": json.dumps(
            {
                "workspace_container": {
                    "status": "suspended",
                    "provisioner": "k8s",
                    "_snapshot_restore_required": True,
                    "suspended_at": "2026-12-06T10:12:00+00:00",
                }
            }
        ),
    }
    unreadable = {
        "id": "22222222-3333-4444-8555-666666666666",
        "status": "suspended",
        "execution_lane": "stateless",
        "metadata": "not json",
    }
    store = SimpleNamespace(
        list_threads=AsyncMock(return_value=_page([asleep, unreadable])),
        container_workspace_creation_views=AsyncMock(return_value={}),
    )
    dependencies = SimpleNamespace(
        store=store,
        require_approved_user=AsyncMock(return_value={"id": "owner-1"}),
        resolve_cloud_session_url=lambda _thread: None,
        redact_thread_metadata=redact_thread_metadata,
    )
    monkeypatch.setattr(
        admission_router, "read_vm_idle_states", AsyncMock(return_value={})
    )
    app = mount_router(
        admission_router.router,
        factories={"thread_admission_dependencies_factory": lambda: dependencies},
    )

    response = TestClient(app).get("/api/persistent/threads")

    assert response.status_code == 200
    first, second = response.json()["threads"]
    assert first["container_lifecycle"]["state"] == "suspended"
    assert second["container_lifecycle"] is None


def test_list_answers_when_a_workspace_record_status_is_not_text(monkeypatch) -> None:
    asleep = {
        "id": THREAD_ID,
        "status": "suspended",
        "execution_lane": "stateless",
        "metadata": json.dumps(
            {
                "workspace_container": {
                    "status": "suspended",
                    "provisioner": "k8s",
                    "_snapshot_restore_required": True,
                    "suspended_at": "2026-12-06T10:12:00+00:00",
                }
            }
        ),
    }

    def awake(thread_id: str, record_status: object) -> dict:
        return {
            "id": thread_id,
            "status": "active",
            "execution_lane": "stateless",
            "metadata": json.dumps(
                {
                    "workspace_container": {
                        "status": record_status,
                        "provisioner": "k8s",
                        "_snapshot_restore_required": True,
                    }
                }
            ),
        }

    store = SimpleNamespace(
        list_threads=AsyncMock(
            return_value=_page(
                [
                    asleep,
                    awake("22222222-3333-4444-8555-666666666666", ["x"]),
                    awake("33333333-4444-4555-8666-777777777777", {"a": 1}),
                ]
            )
        ),
        container_workspace_creation_views=AsyncMock(return_value={}),
    )
    dependencies = SimpleNamespace(
        store=store,
        require_approved_user=AsyncMock(return_value={"id": "owner-1"}),
        resolve_cloud_session_url=lambda _thread: None,
        redact_thread_metadata=redact_thread_metadata,
    )
    monkeypatch.setattr(
        admission_router, "read_vm_idle_states", AsyncMock(return_value={})
    )
    app = mount_router(
        admission_router.router,
        factories={"thread_admission_dependencies_factory": lambda: dependencies},
    )

    response = TestClient(app).get("/api/persistent/threads")

    assert response.status_code == 200
    first, as_list, as_object = response.json()["threads"]
    assert first["container_lifecycle"]["state"] == "suspended"
    assert as_list["container_lifecycle"] is None
    assert as_object["container_lifecycle"] is None
