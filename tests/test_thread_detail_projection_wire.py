"""``GET /api/persistent/threads/{thread_id}`` returns the owner projection.

``redact_thread_metadata`` itself is covered elsewhere; what no case asserted
before R1.B10 is that the detail route actually runs every row through it.
This drives the mounted router with an owner gate that hands back a raw
``SELECT *``-shaped row and checks the wire: metadata leaves as a parsed object
with binding and process-zero evidence dropped, credential-shaped overrides
redacted, runtime/retirement internals removed, the public retirement state
derived, and mounts projected.
"""

from __future__ import annotations

import json
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock
from datetime import datetime, timezone
from uuid import UUID

import pytest

from fastapi import HTTPException
from fastapi.testclient import TestClient

from orchestrator.routers import thread_session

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
PROJECT_ID = "22222222-3333-4444-8555-666666666666"


class _Store:
    def __init__(self) -> None:
        self.fetchrow = AsyncMock(return_value=None)
        self.container_workspace_creation_views = AsyncMock(return_value={})
        self.container_workspace_network_checks = AsyncMock(return_value={})
        self.ensure_thread_ssh_handle = AsyncMock(return_value="s-minted")
        self.list_thread_mounts = AsyncMock(
            return_value=[
                {
                    "id": 1,
                    "mount_kind": "project",
                    "target_path": "/workspace/project",
                    "source_kind": "project",
                    "source_ref": PROJECT_ID,
                    "backend_id": None,
                }
            ]
        )


def _raw_row() -> dict:
    return {
        "id": THREAD_ID,
        "user_id": "owner-1",
        "ssh_handle": None,
        "metadata": json.dumps(
            {
                "config_override": {"llm": {"api_key": "sk-live-secret"}},
                "_workspace_binding": {"generation": "g", "kind": "remote"},
                "_stateless_workspace_process_zero_observation": {"pid": 1},
                "expert_id": "e-1",
            }
        ),
        "runtime_generation": "33333333-4444-4555-8666-777777777777",
        "runtime_attach_token": "tok",
        "runtime_retirement_token": "retire",
        "runtime_retirement_authorized_at": "2026-09-23T10:00:00Z",
        "runtime_retirement_context": json.dumps({"settle_status": "suspended"}),
        "runtime_retirement_stage_receipt": {"stage": "x"},
    }


def _client(
    store: _Store, row: dict | None = None, *, denied: bool = False
) -> TestClient:
    async def gate(request, gate_store, thread_id):
        del request
        assert gate_store is store and thread_id == THREAD_ID
        if denied:
            raise HTTPException(status_code=403, detail="not owner")
        return {
            "id": "owner-1",
            "is_admin": False,
        }, row if row is not None else _raw_row()

    app = mount_router(
        thread_session.router,
        factories={
            "thread_session_dependencies_factory": (
                lambda: thread_session.ThreadSessionDependencies(
                    store=store,
                    require_thread_owner=gate,
                    require_approved_user=AsyncMock(),
                    resolve_cloud_session_url=lambda thread, mounts: "https://cloud/x",
                    resolve_session_config=AsyncMock(),
                    enforce_session_create_grants=AsyncMock(),
                    tool_view=None,
                )
            )
        },
    )
    return TestClient(app)


def test_detail_route_returns_the_redacted_owner_projection() -> None:
    store = _Store()
    body = _client(store).get(f"/api/persistent/threads/{THREAD_ID}").json()

    metadata = body["metadata"]
    assert isinstance(metadata, dict)
    assert "_workspace_binding" not in metadata
    assert "_stateless_workspace_process_zero_observation" not in metadata
    assert "sk-live-secret" not in json.dumps(body)
    assert metadata["expert_id"] == "e-1"
    for internal in (
        "runtime_generation",
        "runtime_attach_token",
        "runtime_retirement_token",
        "runtime_retirement_authorized_at",
        "runtime_retirement_context",
        "runtime_retirement_stage_receipt",
    ):
        assert internal not in body
    assert body["runtime_retirement_pending"] is True
    assert body["retirement_disposition"] == "suspended"
    assert body["session_runtime_generation"] == _raw_row()["runtime_generation"]


def test_detail_route_hides_the_record_of_the_vm_before() -> None:
    row = _raw_row()
    before = {"replaced_vm": {"ssh_host": "10.1.2.3"}, "rootdisk_found": True}
    vm = {"status": "provisioning", **before}
    row["metadata"] = json.dumps({"vm": vm})
    body = _client(_Store(), row).get(f"/api/persistent/threads/{THREAD_ID}").json()

    assert body["metadata"]["vm"] == {"status": "provisioning"}


def test_detail_route_shows_the_error_of_a_subagent_without_a_credential() -> None:
    row = {
        **_raw_row(),
        "kind": "subagent",
        "subagent_error": "401: Incorrect API key provided: Zq81mRt5vKw0. Check it.",
    }

    body = _client(_Store(), row).get(f"/api/persistent/threads/{THREAD_ID}").json()

    assert (
        body["subagent_error"]
        == "401: Incorrect API key provided: [REDACTED] Check it."
    )


def test_detail_route_projects_settled_permanent_cleanup_as_ending() -> None:
    row = {
        **_raw_row(),
        "status": "ended",
        "execution_lane": "stateless",
        "runtime_retirement_token": None,
        "runtime_retirement_authorized_at": None,
        "runtime_retirement_context": None,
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

    response = _client(_Store(), row).get(f"/api/persistent/threads/{THREAD_ID}")
    assert response.status_code == 200
    body = response.json()
    assert body["runtime_retirement_pending"] is True
    assert body["retirement_disposition"] == "ended"
    assert body["retirement_permanent"] is True
    assert "runtime_retirement_token" not in body
    assert "runtime_retirement_context" not in body
    assert "_stateless_workspace_retirement_settled" not in response.text
    assert "6a5b7eb8-ba34-4179-884d-7da1bee7bcc8" not in response.text


@pytest.mark.parametrize(("make", "public"), END_RECORD_CASES)
def test_detail_route_publishes_no_end_records(make, public) -> None:
    row = {
        **_raw_row(),
        "runtime_retirement_token": None,
        "runtime_retirement_authorized_at": None,
        "runtime_retirement_context": None,
        "runtime_retirement_stage_receipt": None,
        **make(),
        "id": THREAD_ID,
    }

    response = _client(_Store(), row).get(f"/api/persistent/threads/{THREAD_ID}")

    assert response.status_code == 200
    for key in END_RECORD_KEYS:
        assert key not in response.text
    for identity in END_RECORD_IDENTITIES:
        assert identity not in response.text
    body = response.json()
    assert (
        body["runtime_retirement_pending"],
        body["retirement_disposition"],
        body["retirement_permanent"],
    ) == public


@pytest.mark.parametrize(("make", "public", "lifecycle"), WORKSPACE_IDENTITY_CASES)
def test_detail_route_publishes_no_ide_record_claim_record_or_pod_address(
    make, public, lifecycle
) -> None:
    row = {
        **_raw_row(),
        "runtime_retirement_token": None,
        "runtime_retirement_authorized_at": None,
        "runtime_retirement_context": None,
        "runtime_retirement_stage_receipt": None,
        **make(),
        "id": THREAD_ID,
    }

    response = _client(_Store(), row).get(f"/api/persistent/threads/{THREAD_ID}")

    assert response.status_code == 200
    for key in WORKSPACE_IDENTITY_KEYS:
        assert key not in response.text
    for identity in WORKSPACE_IDENTITIES:
        assert identity not in response.text
    body = response.json()
    assert (
        body["runtime_retirement_pending"],
        body["retirement_disposition"],
        body["retirement_permanent"],
    ) == public
    assert body["container_lifecycle"] == lifecycle


def test_detail_route_names_no_pod_uid_in_the_mount_records() -> None:
    row = {
        **_raw_row(),
        "runtime_retirement_token": None,
        "runtime_retirement_authorized_at": None,
        "runtime_retirement_context": None,
        "runtime_retirement_stage_receipt": None,
        **_mounted_cloud_folders(),
        "id": THREAD_ID,
    }

    response = _client(_Store(), row).get(f"/api/persistent/threads/{THREAD_ID}")

    assert response.status_code == 200
    assert POD_UID not in response.text
    # The Cockpit still reads each folder's state from the record.
    assert (
        response.json()["metadata"]["cloud_mount_status"]["mounts"]
        == json.loads(row["metadata"])["cloud_mount_status"]["mounts"]
    )


def test_detail_route_mints_a_missing_handle_and_projects_mounts() -> None:
    store = _Store()
    body = _client(store).get(f"/api/persistent/threads/{THREAD_ID}").json()

    store.ensure_thread_ssh_handle.assert_awaited_once_with(THREAD_ID)
    assert body["ssh_handle"] == "s-minted"
    assert body["cloud_session_url"] == "https://cloud/x"
    assert body["project_ids"] == [PROJECT_ID]
    assert body["mounts"] == [
        {
            "id": "1",
            "mount_kind": "project",
            "target_path": "/workspace/project",
            "source_kind": "project",
            "source_ref": PROJECT_ID,
            "backend_id": None,
        }
    ]


def test_detail_route_still_reads_a_legacy_two_project_session() -> None:
    """New Sessions take one project at most, but one created before that
    rule keeps both project mounts and still opens."""
    other_project = "33333333-4444-4555-8666-777777777777"
    store = _Store()
    store.list_thread_mounts.return_value = [
        *store.list_thread_mounts.return_value,
        {
            "id": 2,
            "mount_kind": "project",
            "target_path": "/workspace/projects/other",
            "source_kind": "project",
            "source_ref": other_project,
            "backend_id": None,
        },
    ]
    response = _client(store).get(f"/api/persistent/threads/{THREAD_ID}")
    assert response.status_code == 200
    assert response.json()["project_ids"] == [PROJECT_ID, other_project]


def test_project_ids_is_the_scope_eligibility_is_authorized_for() -> None:
    """The settings pane asks for eligible connectors with ``project_ids``: it
    is the column, with or without mount rows (main_cloud_as_connectors.md,
    slice 1), so the picker never disagrees with the attach-time check."""
    for mounts in ([], None):
        store = _Store()
        if mounts is not None:
            store.list_thread_mounts.return_value = mounts
        row = {**_raw_row(), "project_id": PROJECT_ID}
        assert _client(store, row).get(f"/api/persistent/threads/{THREAD_ID}").json()[
            "project_ids"
        ] == [PROJECT_ID]


def test_a_legacy_session_lists_its_default_project_mount_too() -> None:
    """Its default-project row is part of the authorized scope (the all-match
    rule counts it), so the picker must count it as well."""
    default_project = "44444444-5555-4666-8777-888888888888"
    store = _Store()
    store.list_thread_mounts.return_value = [
        {
            "id": 3,
            "mount_kind": "project_default",
            "target_path": "",
            "source_kind": "user_home",
            "source_ref": default_project,
            "backend_id": None,
        },
        *store.list_thread_mounts.return_value,
    ]
    body = _client(store).get(f"/api/persistent/threads/{THREAD_ID}").json()
    assert body["project_ids"] == [default_project, PROJECT_ID]


def test_detail_route_reads_one_allowlisted_startup_view_after_owner_gate() -> None:
    store = _Store()
    view = {
        "stage": "scheduling",
        "state": "observing",
        "reason_code": "observation_pending",
        "readiness_deadline_at": None,
        "exit_code": None,
    }
    store.container_workspace_creation_views.return_value = {UUID(THREAD_ID): view}
    body = _client(store).get(f"/api/persistent/threads/{THREAD_ID}").json()
    assert body["workspace_creation"] == view
    store.container_workspace_creation_views.assert_awaited_once_with(
        "thread", [THREAD_ID]
    )


def test_detail_denial_precedes_startup_receipt_read() -> None:
    store = _Store()
    response = _client(store, denied=True).get(f"/api/persistent/threads/{THREAD_ID}")
    assert response.status_code == 403
    store.container_workspace_creation_views.assert_not_awaited()
    store.container_workspace_network_checks.assert_not_awaited()


def test_detail_says_when_the_workspace_passed_its_network_check() -> None:
    store = _Store()
    passed = datetime(2026, 12, 3, 9, 42, 46, tzinfo=timezone.utc)
    store.container_workspace_network_checks.return_value = {UUID(THREAD_ID): passed}
    body = _client(store).get(f"/api/persistent/threads/{THREAD_ID}").json()
    assert body["workspace_network_verified_at"] == "2026-12-03T09:42:46Z"
    store.container_workspace_network_checks.assert_awaited_once_with(
        "thread", [THREAD_ID]
    )
    store.container_workspace_network_checks.return_value = {}
    body = _client(store).get(f"/api/persistent/threads/{THREAD_ID}").json()
    assert body["workspace_network_verified_at"] is None


def test_detail_carries_the_container_lifecycle_of_an_asleep_session() -> None:
    row = {
        **_raw_row(),
        "execution_lane": "stateless",
        "status": "suspended",
        "runtime_retirement_token": None,
        "runtime_retirement_authorized_at": None,
        "runtime_retirement_context": None,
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

    body = _client(_Store(), row).get(f"/api/persistent/threads/{THREAD_ID}").json()

    assert body["container_lifecycle"]["state"] == "suspended"
    assert body["workspace_lifecycle"] is None
    # The asleep record itself stays public as it was.
    assert (
        body["metadata"]["workspace_container"]
        == json.loads(row["metadata"])["workspace_container"]
    )


@pytest.mark.parametrize("permanent", [False, True])
@pytest.mark.parametrize("authorized", [False, True])
def test_detail_preserves_raw_status_but_hides_ready_during_authorized_end(
    permanent, authorized
):
    from .test_vm_idle_public import _thread_owner

    row = {**_raw_row(), **_thread_owner(), "id": THREAD_ID, "ssh_handle": "s-owner"}
    row.update(
        runtime_retirement_token="retire",
        runtime_retirement_authorized_at="2026-09-27T10:00:00Z" if authorized else None,
        runtime_retirement_context={"settle_status": "ended"},
        runtime_retirement_permanent=permanent,
        workspace_idle_episode=None,
    )

    class Store(_Store):
        @asynccontextmanager
        async def acquire(self):
            yield self

        async def fetch(self, query, owner_kind, ids):
            assert owner_kind == "thread" and [str(i) for i in ids] == [THREAD_ID]
            return [row]

    body = _client(Store(), row).get(f"/api/persistent/threads/{THREAD_ID}").json()
    assert body["status"] == "active"
    assert body["runtime_retirement_pending"] is authorized
    assert body["retirement_disposition"] == ("ended" if authorized else None)
    assert body["retirement_permanent"] is (authorized and permanent)
    assert body["workspace_lifecycle"] == (None if authorized else {"state": "ready"})
    assert "ended_at" not in body


UPGRADE_RECORD = {
    "upgrade_config": {"image": "registry.example/c:1"},
    "upgrade_sources": {"tier": "explicit", "template": "explicit"},
}


def _upgrading_metadata() -> str:
    return json.dumps(
        {
            "config_override": {"workspace": {"backend": "sandbox"}},
            "workspace_container": {
                "status": "pending",
                "provisioner": "k8s",
                **UPGRADE_RECORD,
                "seed_from": {
                    "backend": "virtual",
                    "prefix": f"threads/{THREAD_ID}/",
                    "binding": {"kind": "virtual", "backing_id": "rclone:" + "a" * 64},
                },
            },
        }
    )


def test_detail_projects_a_failed_stateless_upgrade() -> None:
    store = _Store()
    attention = {
        "stage": "readiness",
        "state": "attention",
        "reason_code": "invalid_image",
        "readiness_deadline_at": None,
    }
    store.container_workspace_creation_views.return_value = {UUID(THREAD_ID): attention}
    row = _raw_row()
    row["metadata"] = _upgrading_metadata()
    body = _client(store, row).get(f"/api/persistent/threads/{THREAD_ID}").json()
    assert body["workspace_upgrade"] == {
        "target_tier": "sandbox",
        "phase": "failed",
        "reason_code": "invalid_image",
    }
    # The copy source carries the old binding; ``workspace_upgrade`` is the
    # public field.
    assert body["metadata"]["workspace_container"] == {
        "status": "pending",
        "provisioner": "k8s",
        **UPGRADE_RECORD,
    }


def test_detail_has_no_upgrade_projection_without_a_seed_marker() -> None:
    body = _client(_Store()).get(f"/api/persistent/threads/{THREAD_ID}").json()
    assert body["workspace_upgrade"] is None


@pytest.mark.parametrize("status", ["ended", "suspended"])
def test_detail_has_no_upgrade_projection_once_the_session_stops(status) -> None:
    row = {**_raw_row(), "status": status, "metadata": _upgrading_metadata()}
    body = _client(_Store(), row).get(f"/api/persistent/threads/{THREAD_ID}").json()
    assert body["workspace_upgrade"] is None


GENERATION = "33333333-4444-4555-8666-777777777777"


def _pinned_row() -> dict:
    row = _raw_row()
    row.update(
        execution_lane="pinned",
        status="active",
        runtime_retirement_token=None,
        runtime_retirement_authorized_at=None,
        runtime_retirement_context=None,
        metadata=json.dumps({"config_override": {"workspace": {"backend": "virtual"}}}),
    )
    return row


def test_detail_projects_a_requested_vm_upgrade() -> None:
    store = _Store()
    store.fetchrow = AsyncMock(
        return_value={"id": "r-1", "outcome": None, "error_code": None, "payload": {}}
    )
    body = (
        _client(store, _pinned_row()).get(f"/api/persistent/threads/{THREAD_ID}").json()
    )
    assert body["workspace_upgrade"] == {"target_tier": "vm", "phase": "requested"}
    assert store.fetchrow.await_args.args[1:] == (THREAD_ID, GENERATION)


def test_detail_projects_a_cancelled_vm_upgrade_after_resume() -> None:
    store = _Store()
    store.fetchrow = AsyncMock(
        return_value={
            "id": "r-1",
            "outcome": "rejected",
            "error_code": "upgrade_cancelled",
            "payload": {},
        }
    )
    body = (
        _client(store, _pinned_row()).get(f"/api/persistent/threads/{THREAD_ID}").json()
    )
    assert body["workspace_upgrade"] == {
        "target_tier": "vm",
        "phase": "failed",
        "reason_code": "upgrade_cancelled",
    }


def test_detail_reads_no_upgrade_request_for_a_stateless_row() -> None:
    store = _Store()
    row = _pinned_row()
    row["execution_lane"] = "stateless"
    _client(store, row).get(f"/api/persistent/threads/{THREAD_ID}")
    store.fetchrow.assert_not_awaited()


def test_detail_hides_the_vm_upgrade_seed_but_projects_its_phase() -> None:
    marker = {
        "control_request_id": "55555555-5555-4555-8555-555555555555",
        "state": "pending",
        "source": {
            "backend": "virtual",
            "prefix": f"threads/{THREAD_ID}/",
            "binding": {"kind": "virtual", "backing_id": "rclone:" + "a" * 64},
        },
    }
    row = _pinned_row()
    row["metadata"] = json.dumps(
        {
            "config_override": {"workspace": {"backend": "vm"}},
            "vm": {"status": "provisioning", "upgrade_seed": marker},
        }
    )
    body = _client(_Store(), row).get(f"/api/persistent/threads/{THREAD_ID}").json()
    # Built from the raw row: the marker drives the phase.
    assert body["workspace_upgrade"] == {"target_tier": "vm", "phase": "provisioning"}
    # The marker's source carries the old workspace binding, like C1's
    # ``seed_from``; ``workspace_upgrade`` is the public field.
    assert body["metadata"]["vm"] == {"status": "provisioning"}


def test_detail_hides_the_upgrade_source_the_vm_install_keeps() -> None:
    """E4: the copy an abort restores names the old storage, like the seed."""
    row = _pinned_row()
    row["metadata"] = json.dumps(
        {
            "config_override": {"workspace": {"backend": "vm"}},
            "vm": {
                "status": "provisioning",
                "upgrade_source": {
                    "backend": "virtual",
                    "workspace": {"backend": "virtual"},
                    "workspace_contract": None,
                    "binding": {"kind": "virtual", "backing_id": "rclone:" + "a" * 64},
                },
            },
        }
    )
    body = _client(_Store(), row).get(f"/api/persistent/threads/{THREAD_ID}").json()
    assert body["metadata"]["vm"] == {"status": "provisioning"}
