"""Direct seam tests for B09's thread lifecycle owners."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient
import pytest

from orchestrator.routers import thread_lifecycle as routes
from orchestrator.schemas.thread_lifecycle import ThreadRewindRequest
from orchestrator.services import thread_resume, thread_retirement


def _route_app(label: str) -> tuple[FastAPI, SimpleNamespace, SimpleNamespace]:
    app = FastAPI()
    app.include_router(routes.router)
    store = SimpleNamespace(label=label)
    retirement = SimpleNamespace(end_thread_flow=AsyncMock(return_value={"end": label}))
    resume = SimpleNamespace(
        resume_thread=AsyncMock(return_value={"resume": label}),
        rewind_thread_detached=AsyncMock(return_value={"rewind": label}),
    )

    async def require_owner(request, candidate_store, thread_id):
        assert request.app is app
        assert candidate_store is store
        return {"id": f"user-{label}"}, {"id": thread_id, "owner": label}

    app.state.thread_lifecycle_dependencies_factory = lambda: (
        routes.ThreadLifecycleRouteDependencies(
            store=store,
            retirement=retirement,
            resume=resume,
            require_thread_owner=require_owner,
        )
    )
    return app, retirement, resume


def test_thread_lifecycle_routes_are_application_isolated() -> None:
    app_a, retirement_a, resume_a = _route_app("a")
    app_b, retirement_b, resume_b = _route_app("b")

    with TestClient(app_a) as client_a, TestClient(app_b) as client_b:
        assert client_a.delete(
            "/api/persistent/threads/t1", params={"permanent": True, "force": True}
        ).json() == {"end": "a"}
        assert client_b.post("/api/persistent/threads/t2/resume").json() == {
            "resume": "b"
        }
        assert client_a.post(
            "/api/agents/threads/t3/rewind",
            json={"message_id": "m1", "mode": "conversation"},
        ).json() == {"rewind": "a"}

    retirement_a.end_thread_flow.assert_awaited_once_with(
        "t1",
        {"id": "t1", "owner": "a"},
        permanent=True,
        force=True,
        abandon_uploads=True,
    )
    retirement_b.end_thread_flow.assert_not_awaited()
    resume_b.resume_thread.assert_awaited_once_with(
        "t2", {"id": "user-b"}, {"id": "t2", "owner": "b"}, None
    )
    resume_a.rewind_thread_detached.assert_awaited_once()


class _MarkerStore:
    """The End marker's two store calls, with the column as a field: the
    write answers the value it wrote, the clear is a compare-and-delete."""

    def __init__(self, calls: list[tuple], *, fail: Exception | None = None) -> None:
        self.calls = calls
        self.fail = fail
        self.marker: str | None = None
        self.written = 0

    async def mark_thread_ended_by_user(self, thread_id: str) -> str | None:
        self.calls.append(("mark", thread_id))
        if self.fail is not None:
            raise self.fail
        self.written += 1
        self.marker = f"marker-{self.written}"
        return self.marker

    async def clear_thread_ended_by_user(self, thread_id: str, marker: str) -> bool:
        self.calls.append(("clear", thread_id, marker))
        if self.fail is not None:
            raise self.fail
        if self.marker != marker:
            return False
        self.marker = None
        return True


def _end_marker_app(
    end_thread_flow: AsyncMock, *, fail: Exception | None = None
) -> tuple[FastAPI, list[tuple], _MarkerStore]:
    calls: list[tuple] = []
    store = _MarkerStore(calls, fail=fail)

    async def end(thread_id, thread, *, abandon_uploads, **options):
        # Only a person's forced End gives up files that are not uploaded.
        assert abandon_uploads is options["force"]
        calls.append(("end", thread_id))
        return await end_thread_flow(thread_id, thread, **options)

    app = FastAPI()
    app.include_router(routes.router)

    async def require_owner(request, candidate_store, thread_id):
        return {"id": "user-1"}, {"id": thread_id}

    app.state.thread_lifecycle_dependencies_factory = lambda: (
        routes.ThreadLifecycleRouteDependencies(
            store=store,
            retirement=SimpleNamespace(end_thread_flow=end),
            resume=SimpleNamespace(),
            require_thread_owner=require_owner,
        )
    )
    return app, calls, store


def test_the_owners_end_is_marked_before_the_retirement_and_a_delete_is_not() -> None:
    """D24 (legion_view_on_the_new_chat_landing.md): the End route, which the
    End button, the Cockpit's /done and the MCP end tool all call, marks the
    owner's End in the row before the retirement flow runs; a permanent
    delete removes the row and marks nothing."""
    flow = AsyncMock(return_value={"status": "ending"})
    app, calls, store = _end_marker_app(flow)

    with TestClient(app) as client:
        assert client.delete("/api/persistent/threads/t1").json() == {
            "status": "ending"
        }
        assert calls == [("mark", "t1"), ("end", "t1")]
        assert store.marker == "marker-1"

        calls.clear()
        client.delete("/api/persistent/threads/t2", params={"permanent": True})
        assert calls == [("end", "t2")]

    assert [call.kwargs for call in flow.await_args_list] == [
        {"permanent": False, "force": False, "by_a_person": True},
        {"permanent": True, "force": False},
    ]


@pytest.mark.parametrize("read", ["lost", "saved", "fails"])
def test_the_answer_of_an_end_says_that_nothing_was_saved(read) -> None:
    app, _calls, store = _end_marker_app(AsyncMock(return_value={"status": "ended"}))
    held = {"lets_go": "no_store", "runtime_generation": "g1"}
    row = {
        "status": "ended",
        "runtime_generation": "g1",
        "metadata": {"vm_end": {"held_end": held if read == "lost" else {}}},
    }
    store.get_thread = AsyncMock(
        return_value=row, side_effect=RuntimeError("gone") if read == "fails" else None
    )

    with TestClient(app) as client:
        answer = client.delete("/api/persistent/threads/t1").json()

    assert answer.pop("status") == "ended"
    if read == "lost":
        assert answer.pop("vm_files_not_saved") == "no_snapshot_store"
        assert "no snapshot store" in answer.pop("message")
    assert answer == {}


_TURN_IN_FLIGHT = {
    "code": "turn_in_flight",
    "message": "The agent is mid-turn on this session. Retry with force=true.",
}
_STATELESS_BUSY = {"code": "stateless_end_busy", "state": "busy", "reason": "leased"}


@pytest.mark.parametrize(
    ("status", "detail"),
    [
        (409, _TURN_IN_FLIGHT),
        (409, _STATELESS_BUSY),
        (409, {"code": "session_vm_is_starting"}),
        (409, {"code": "session_vm_did_not_start"}),
        (409, {"code": "session_vm_start_needs_help"}),
        (409, {"code": "vm_stop_needs_help"}),
        (503, {"code": "vm_check_failed"}),
    ],
)
def test_an_end_refused_before_it_starts_takes_its_own_marker_back(
    status, detail
) -> None:
    """A 409 turn in flight (the Cockpit then asks, and the owner may decline),
    a busy stateless unit, a VM whose disk is not the session's or cannot be asked
    about, or one that a wake still waits for: End never began, so an idle end later
    must not pass for the owner's. The route removes the value it wrote and answers the refusal
    unchanged."""
    flow = AsyncMock(side_effect=HTTPException(status_code=status, detail=detail))
    app, calls, store = _end_marker_app(flow)

    with TestClient(app) as client:
        response = client.delete("/api/persistent/threads/t1")

    assert response.status_code == status
    assert response.json() == {"detail": detail}
    assert calls == [("mark", "t1"), ("end", "t1"), ("clear", "t1", "marker-1")]
    assert store.marker is None


@pytest.mark.parametrize(
    ("status", "detail"),
    [
        # The stateless "retry End" fence: End may have begun.
        (503, "Stateless retirement token is malformed"),
        (503, {"code": "pinned_retirement_preflight_busy"}),
        (503, {"code": "pinned_retirement_retry_pending"}),
        (409, {"code": "pinned_retirement_conflict", "reason": "pending"}),
        (409, "Thread runtime generation changed"),
        # End began and waits for files that are not uploaded yet.
        (409, {"code": "cloud_uploads_pending", "folders": []}),
    ],
)
def test_an_end_that_may_have_begun_keeps_its_marker(status, detail) -> None:
    flow = AsyncMock(side_effect=HTTPException(status_code=status, detail=detail))
    app, calls, store = _end_marker_app(flow)

    with TestClient(app) as client:
        response = client.delete("/api/persistent/threads/t1")

    assert response.status_code == status
    assert calls == [("mark", "t1"), ("end", "t1")]
    assert store.marker == "marker-1"


_WAITS = {"folder": "docs", "count": 1, "files": ["a.txt"]}
_PUT_ASIDE = {
    "folder": "old",
    "count": 1,
    "files": ["draft.odt"],
    "kept_in": "~/unsent-cloud-files/old-20261225T010000Z",
}
_WAIT_FOR_THEM = (
    "Files in a cloud folder are not uploaded yet. Try again in a moment, or end "
    "the session anyway with force=true: files that are not uploaded by then are "
    "listed and may be lost."
)
_COPY_THEM = (
    "Files of a cloud folder that were not uploaded are in "
    "~/unsent-cloud-files/old-20261225T010000Z in the session's home folder. A "
    "permanent delete removes them. To keep them, resume the session if it has "
    "ended, and copy them. To delete the session anyway, use force=true. A turn that "
    "is running by then is stopped, and files that are not uploaded are lost."
)


@pytest.mark.parametrize(
    ("record", "uploading", "message"),
    [
        ([], [_WAITS], _WAIT_FOR_THEM),
        ([_PUT_ASIDE], [], _COPY_THEM),
        ([_PUT_ASIDE], [_WAITS], f"{_WAIT_FOR_THEM} {_COPY_THEM}"),
        # Too many places to name: the directory that has them all.
        (
            [{**_PUT_ASIDE, "kept_in": f"~/unsent-cloud-files/{n}"} for n in "abcd"],
            [],
            _COPY_THEM.replace("/old-20261225T010000Z", ""),
        ),
    ],
)
def test_a_refused_delete_says_how_each_file_can_be_kept(
    record, uploading, message
) -> None:
    """Waiting helps a file that still uploads. One that was put aside goes with
    the next Delete, however long that waits."""
    refusal = thread_retirement.cloud_uploads_pending(uploading, record=record)
    flow = AsyncMock(side_effect=refusal)
    app, _, _ = _end_marker_app(flow)

    with TestClient(app) as client:
        response = client.delete("/api/persistent/threads/t1?permanent=true")

    assert response.status_code == 409
    assert response.json() == {
        "detail": {
            "code": "cloud_uploads_pending",
            "message": message,
            "folders": [*record, *uploading],
        }
    }


def test_a_refused_end_never_takes_back_a_later_ends_marker() -> None:
    """A second End marks while the first is still in the retirement flow;
    the first is then refused. Its compare-and-delete names only its own
    value, so the later End's marker stays."""
    app_holder: dict[str, _MarkerStore] = {}

    async def refused_after_a_later_end(thread_id, thread, **_options):
        await app_holder["store"].mark_thread_ended_by_user(thread_id)
        raise HTTPException(status_code=409, detail=_TURN_IN_FLIGHT)

    app, calls, store = _end_marker_app(
        AsyncMock(side_effect=refused_after_a_later_end)
    )
    app_holder["store"] = store

    with TestClient(app) as client:
        assert client.delete("/api/persistent/threads/t1").status_code == 409

    assert calls == [
        ("mark", "t1"),
        ("end", "t1"),
        ("mark", "t1"),
        ("clear", "t1", "marker-1"),
    ]
    assert store.marker == "marker-2"


@pytest.mark.parametrize(
    "failure", [RuntimeError("pool closed"), TimeoutError("pool acquire")]
)
def test_a_failing_marker_store_never_holds_end_up(failure) -> None:
    """Best effort against any failure short of cancellation, not only a
    PostgreSQL error: End runs unmarked, and a refusal is answered as it
    came even when taking the marker back fails too."""
    done = AsyncMock(return_value={"status": "ending"})
    app, calls, _store = _end_marker_app(done, fail=failure)
    with TestClient(app) as client:
        assert client.delete("/api/persistent/threads/t1").json() == {
            "status": "ending"
        }
    assert calls == [("mark", "t1"), ("end", "t1")]

    refused = AsyncMock(
        side_effect=HTTPException(status_code=409, detail=_TURN_IN_FLIGHT)
    )
    app, calls, store = _end_marker_app(refused)
    store.fail = None

    async def clear_fails(thread_id: str, marker: str) -> bool:
        calls.append(("clear", thread_id, marker))
        raise failure

    store.clear_thread_ended_by_user = clear_fails
    with TestClient(app) as client:
        response = client.delete("/api/persistent/threads/t1")
    assert response.status_code == 409
    assert response.json() == {"detail": _TURN_IN_FLIGHT}
    assert calls == [("mark", "t1"), ("end", "t1"), ("clear", "t1", "marker-1")]


@pytest.mark.asyncio
async def test_a_cancelled_marker_write_is_not_swallowed() -> None:
    store = SimpleNamespace(
        mark_thread_ended_by_user=AsyncMock(side_effect=asyncio.CancelledError)
    )
    retirement = SimpleNamespace(end_thread_flow=AsyncMock())

    async def require_owner(_request, _store, thread_id):
        return {"id": "user-1"}, {"id": thread_id}

    dependencies = routes.ThreadLifecycleRouteDependencies(
        store=store,
        retirement=retirement,
        resume=SimpleNamespace(),
        require_thread_owner=require_owner,
    )
    with pytest.raises(asyncio.CancelledError):
        await routes.end_thread("t1", None, False, False, dependencies=dependencies)
    retirement.end_thread_flow.assert_not_awaited()


@pytest.mark.asyncio
async def test_late_cloud_registry_does_not_let_stale_callback_evict_successor() -> (
    None
):
    tasks: dict[str, asyncio.Task[None]] = {}
    dependencies = SimpleNamespace(late_cloud_setup_tasks=tasks)
    first_gate = asyncio.Event()
    second_gate = asyncio.Event()

    async def wait_on(gate: asyncio.Event) -> None:
        await gate.wait()

    first = asyncio.create_task(wait_on(first_gate))
    second = asyncio.create_task(wait_on(second_gate))
    thread_resume.register_late_cloud_setup("t1", first, dependencies=dependencies)
    thread_resume.register_late_cloud_setup("t1", second, dependencies=dependencies)

    first_gate.set()
    await first
    await asyncio.sleep(0)
    assert tasks["t1"] is second

    second_gate.set()
    await second
    await asyncio.sleep(0)
    assert "t1" not in tasks


@pytest.mark.asyncio
async def test_background_push_workspace_preserves_exact_sandbox_identity() -> None:
    payload = {
        "workspace_generation": "g1",
        "workspace_provisioner": "k8s",
        "status": "ready",
        "pod_ip": "10.0.0.2",
        "pod_port": 2222,
        "ssh_key_path": "/keys/id",
        "workspace_runtime_incarnation": "pod-uid",
        "workspace_ssh_host_key_fingerprint": "SHA256:key",
        "cloud_sync": {"driver": "sync"},
    }
    dependencies = SimpleNamespace(
        require_stateless_workspace=Mock(return_value="sandbox"),
        agent_get_thread_workspace_locked=AsyncMock(return_value=payload),
        inject_lite_workspace_config=Mock(),
    )

    result = await thread_resume.resolve_background_push_workspace(
        {"id": "t1"}, dependencies=dependencies
    )

    assert result == {
        "workspace": {
            "backend": "sandbox",
            "host": "10.0.0.2",
            "port": 2222,
            "key_path": "/keys/id",
            "workspace_generation": "g1",
            "runtime_incarnation": "pod-uid",
            "host_key_fingerprint": "SHA256:key",
        },
        "cloud_sync": {"driver": "sync"},
    }


@pytest.mark.asyncio
async def test_detached_rewind_refuses_stateless_before_database_mutation() -> None:
    store = SimpleNamespace(
        get_live_thread_message=AsyncMock(),
        apply_thread_rewind=AsyncMock(),
    )
    with pytest.raises(HTTPException) as raised:
        await thread_resume.rewind_thread_detached(
            "t1",
            {"id": "u1"},
            {"id": "t1", "execution_lane": "stateless"},
            ThreadRewindRequest(message_id="m1"),
            dependencies=SimpleNamespace(store=store),
        )

    assert getattr(raised.value, "status_code", None) == 409
    store.get_live_thread_message.assert_not_awaited()
    store.apply_thread_rewind.assert_not_awaited()


@pytest.mark.asyncio
async def test_stateless_retirement_refuses_unattested_physical_runtime() -> None:
    """A historical row without an immutable runtime UID cannot enter cleanup."""

    store = SimpleNamespace(
        get_thread=AsyncMock(
            return_value={
                "id": "t1",
                "status": "ended",
                "execution_lane": "stateless",
                "metadata": {
                    "workspace_container": {
                        "status": "ready",
                        "provisioner": "k8s",
                    },
                    "_workspace_binding": {"backing_id": "k8s-pod:workspace-t1"},
                },
            }
        )
    )

    with pytest.raises(HTTPException) as raised:
        await thread_retirement.reconcile_stateless_thread_retirement(
            "t1",
            force=True,
            permanent=False,
            dependencies=SimpleNamespace(
                store=store,
                agent_provisioner=SimpleNamespace(),
                container_provisioner=SimpleNamespace(),
                workspace_suspension_service=SimpleNamespace(),
                build_agent_cloud_mount=AsyncMock(),
                logger=Mock(),
            ),
        )

    assert raised.value.status_code == 503
    assert "exact UID" in str(raised.value.detail)
