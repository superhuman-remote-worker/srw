from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

# R1.B06: this operation moved to services/run_queue_admin.
from orchestrator.services import run_queue_admin  # noqa: E402
from fastapi import HTTPException
from orchestrator.application import access as access_composition
from orchestrator.application import sessions as sessions_composition


def _valid_sandbox_thread(**metadata_overrides):
    generation = "11111111-1111-4111-8111-111111111111"
    runtime = "22222222-2222-4222-8222-222222222222"
    metadata = {
        "config_override": {"workspace": {"backend": "sandbox"}},
        "workspace_container": {
            "status": "ready",
            "provisioner": "k8s",
            "pod_ip": "10.42.0.25",
            "port": 30022,
            "pod_name": "ws-thread-thread-a",
            "namespace": "agent-workspaces",
            "_canvas_workspace_generation": generation,
            "_runtime_incarnation": runtime,
        },
        "_workspace_binding": {
            "generation": generation,
            "kind": "remote",
            "backing_id": "k8s-pod:agent-workspaces:pod-uid",
            "ssh_host_key_fingerprint": "SHA256:trusted",
        },
        **metadata_overrides,
    }
    return {
        "id": "thread-a",
        "execution_lane": "stateless",
        "status": "active",
        "metadata": metadata,
    }


def _ide_dependencies(db, proxy, **gates):
    """Bind the IDE router's collaborators the way the application does.

    ``store`` and ``ide_proxy`` used to be ``main`` globals these tests
    patched; they are dataclass fields now, and the auth gates are fields too
    rather than module attributes, so an override has to be passed in.
    """
    from orchestrator.routers.ide import IdeDependencies

    return IdeDependencies(
        store=db,
        ide_sessions=MagicMock(),
        ide_proxy=proxy,
        **gates,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["suspended", "ended"])
async def test_stale_ready_stateless_ide_refuses_nonactive_lifecycle(status):
    from orchestrator.services.ide_proxy_gateway import (
        _require_stateless_ide_lifecycle,
    )

    thread = {
        "id": "thread-a",
        "execution_lane": "stateless",
        "status": status,
        "metadata": {"workspace_container": {"status": "ready"}},
    }
    db = MagicMock()
    db.get_thread = AsyncMock(return_value=thread)
    proxy = MagicMock()
    with pytest.raises(HTTPException) as exc:
        await _require_stateless_ide_lifecycle("thread-a", store=db, ide_proxy=proxy)

    assert exc.value.status_code == 409
    proxy.evict.assert_called_once_with("thread-a")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "marker_key",
    [
        "_stateless_workspace_retirement_pending",
        "_stateless_claim_retirement",
        "_stateless_claim_loss_hold",
        "_stateless_claim_losses",
    ],
)
@pytest.mark.parametrize("value", [None, False, 0, "", [], {}])
async def test_present_falsey_stop_marker_refuses_ide(marker_key, value):
    from orchestrator.services.ide_proxy_gateway import (
        _require_stateless_ide_lifecycle,
    )

    thread = {
        "id": "thread-a",
        "execution_lane": "stateless",
        "status": "active",
        "metadata": {marker_key: value},
    }
    db = MagicMock()
    db.get_thread = AsyncMock(return_value=thread)
    with pytest.raises(HTTPException) as exc:
        await _require_stateless_ide_lifecycle(
            "thread-a", store=db, ide_proxy=MagicMock()
        )

    assert exc.value.status_code == 409


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "config_override",
    [
        {"workspace": {"backend": "sandbox"}, "officer": []},
        {
            "workspace": {"backend": "sandbox"},
            "officer": {"enabled": "yes"},
        },
        {
            "workspace": {"backend": "sandbox"},
            "officer": {"conference": True},
        },
        {"workspace": {"backend": "docker"}},
        {"workspace": {"backend": "virtual"}},
    ],
)
async def test_stateless_ide_refuses_unsupported_session_class_or_workspace(
    config_override,
):
    from orchestrator.services.ide_proxy_gateway import (
        _require_stateless_ide_lifecycle,
    )

    thread = _valid_sandbox_thread(config_override=config_override)
    db = MagicMock()
    db.get_thread = AsyncMock(return_value=thread)
    proxy = MagicMock()
    with pytest.raises(HTTPException) as exc:
        await _require_stateless_ide_lifecycle("thread-a", store=db, ide_proxy=proxy)

    assert exc.value.status_code == 409
    proxy.evict.assert_called_once_with("thread-a")


@pytest.mark.asyncio
async def test_valid_stateless_sandbox_ide_is_admitted_and_pinned_is_unchanged():
    from orchestrator.services.ide_proxy_gateway import (
        _require_stateless_ide_lifecycle,
    )

    db = MagicMock()
    db.get_thread = AsyncMock(
        side_effect=[
            _valid_sandbox_thread(),
            {
                "id": "thread-pinned",
                "execution_lane": "pinned",
                "status": "suspended",
                "metadata": {"config_override": "malformed"},
            },
        ]
    )
    proxy = MagicMock()
    await _require_stateless_ide_lifecycle("thread-a", store=db, ide_proxy=proxy)
    await _require_stateless_ide_lifecycle("thread-pinned", store=db, ide_proxy=proxy)

    proxy.evict.assert_called_once_with("thread-a")


@pytest.mark.asyncio
async def test_http_virtual_stateless_ide_refuses_before_proxy_resolution():
    from orchestrator.routers.ide import ide_proxy_http

    thread = _valid_sandbox_thread(
        config_override={"workspace": {"backend": "virtual"}}
    )
    db = MagicMock()
    db.get_thread = AsyncMock(return_value=thread)
    proxy = MagicMock()
    proxy.resolve_pod_ip = AsyncMock()
    request = MagicMock()
    request.headers = {}
    request.method = "GET"
    with pytest.raises(HTTPException) as exc:
        await ide_proxy_http(
            request,
            "thread-a",
            "",
            dependencies=_ide_dependencies(
                db,
                proxy,
                require_approved_user=AsyncMock(return_value={"id": "u"}),
                user_can_access_ide_entity=AsyncMock(return_value=True),
            ),
        )

    assert exc.value.status_code == 409
    proxy.resolve_pod_ip.assert_not_awaited()


@pytest.mark.asyncio
async def test_ws_malformed_stateless_class_refuses_before_proxy_resolution():
    from orchestrator.routers.ide import ide_proxy_ws

    thread = _valid_sandbox_thread(
        config_override={
            "workspace": {"backend": "sandbox"},
            "officer": {"enabled": "yes"},
        }
    )
    db = MagicMock()
    db.get_thread = AsyncMock(return_value=thread)
    proxy = MagicMock()
    proxy.resolve_pod_ip = AsyncMock()
    ws = MagicMock()
    ws.close = AsyncMock()
    await ide_proxy_ws(
        ws,
        "thread-a",
        "",
        dependencies=_ide_dependencies(
            db,
            proxy,
            resolve_ws_user=AsyncMock(return_value={"id": "u", "is_approved": True}),
            user_can_access_ide_entity=AsyncMock(return_value=True),
        ),
    )

    ws.close.assert_awaited_once_with(
        code=4409,
        reason="Workspace lifecycle fenced",
    )
    proxy.resolve_pod_ip.assert_not_awaited()


@pytest.mark.asyncio
async def test_http_stateless_remote_is_contained_before_network_connect():
    from orchestrator.routers.ide import ide_proxy_http

    db = MagicMock()
    db.get_thread = AsyncMock(return_value=_valid_sandbox_thread())
    proxy = MagicMock()
    target = MagicMock()
    target.backend = "k8s"
    target.host = "10.0.0.2"
    target.authority = "10.0.0.2:38080"
    # Explicit, not left to the mock: an unset attribute auto-vivifies to a
    # truthy MagicMock, which would look like a bound credential and let this
    # very containment pass by accident.
    target.credential = None
    proxy.resolve_target = AsyncMock(return_value=target)
    request = MagicMock()
    request.headers = {}
    request.method = "GET"
    request.url.query = ""
    request.client = None
    with (
        patch(
            "orchestrator.services.ssh_helpers.orchestrator_can_reach",
            return_value=True,
        ),
        patch("httpx.AsyncClient") as client,
        pytest.raises(HTTPException) as exc,
    ):
        await ide_proxy_http(
            request,
            "thread-a",
            "workspace",
            dependencies=_ide_dependencies(
                db,
                proxy,
                require_approved_user=AsyncMock(return_value={"id": "u"}),
                user_can_access_ide_entity=AsyncMock(return_value=True),
            ),
        )

    assert exc.value.status_code == 503
    assert exc.value.detail["code"] == "ide_remote_transport_unavailable"
    proxy.resolve_target.assert_awaited_once_with("thread-a")
    client.assert_not_called()


@pytest.mark.asyncio
async def test_ws_stateless_remote_without_a_credential_is_refused():
    """A remote stream is opened only once its runtime can refuse a stranger.

    Was an unconditional refusal while code-server ran `auth: none`. The rule
    is now the same as the HTTP transport's: no credential, no stream — and
    still decided before `accept()` and before any upstream handshake, so a
    browser never gets an open socket it cannot use.
    """
    from orchestrator.routers.ide import ide_proxy_ws

    db = MagicMock()
    db.get_thread = AsyncMock(return_value=_valid_sandbox_thread())
    proxy = MagicMock()
    target = MagicMock()
    target.backend = "k8s"
    target.host = "10.0.0.2"
    target.authority = "10.0.0.2:38080"
    # Explicit: an unset attribute auto-vivifies truthy and would read as a
    # bound credential.
    target.credential = None
    proxy.resolve_target = AsyncMock(return_value=target)
    ws = MagicMock()
    ws.url.query = ""
    ws.accept = AsyncMock()
    ws.close = AsyncMock()
    ws.receive = AsyncMock(return_value={"type": "websocket.disconnect"})
    ws.send_text = AsyncMock()
    ws.send_bytes = AsyncMock()
    connected_urls = []

    class _Upstream:
        async def send(self, _message):
            return None

        def __aiter__(self):
            async def empty():
                if False:
                    yield None

            return empty()

    class _Connection:
        async def __aenter__(self):
            return _Upstream()

        async def __aexit__(self, *_args):
            return False

    def connect(url, **_kwargs):
        connected_urls.append(url)
        return _Connection()

    with (
        patch(
            "orchestrator.services.ssh_helpers.orchestrator_can_reach",
            return_value=True,
        ),
        patch("websockets.connect", side_effect=connect),
    ):
        await ide_proxy_ws(
            ws,
            "thread-a",
            "workspace",
            dependencies=_ide_dependencies(
                db,
                proxy,
                resolve_ws_user=AsyncMock(
                    return_value={"id": "u", "is_approved": True}
                ),
                user_can_access_ide_entity=AsyncMock(return_value=True),
            ),
        )

    assert connected_urls == []
    ws.accept.assert_not_awaited()
    ws.close.assert_awaited_once_with(
        code=4503,
        reason="ide_remote_transport_unavailable",
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "marker_key",
    [
        "_stateless_workspace_retirement_pending",
        "_stateless_claim_retirement",
        "_stateless_claim_loss_hold",
        "_stateless_claim_losses",
    ],
)
@pytest.mark.parametrize("value", [None, False, 0, "", [], {}])
async def test_present_falsey_stop_marker_refuses_admin_unpark(marker_key, value):
    from orchestrator import main

    conn = MagicMock()
    conn.fetchrow = AsyncMock(
        return_value={
            "execution_lane": "stateless",
            "metadata": {marker_key: value},
        }
    )

    @asynccontextmanager
    async def _acquire():
        yield conn

    db = MagicMock()
    db.acquire = _acquire
    with (
        patch.object(main.app.state.resources, "postgres_db", db),
        patch.object(access_composition, "require_admin", AsyncMock()),
        pytest.raises(HTTPException) as exc,
    ):
        await run_queue_admin.unpark_run_queue_unit(
            "11111111-1111-4111-8111-111111111111",
            dependencies=sessions_composition.run_queue_admin_dependencies(
                main.app.state.resources
            ),
        )

    assert exc.value.status_code == 409


# The browser IDE of a Session while its workspace is being restored, released
# or asleep. The status GET, the websocket and the proxy service run their
# production code; the Session's row (a plain dictionary) and the cluster's read
# of its Pod are the only fakes. The IDE never wakes a Session and its GET stays
# a read.

_LIVE_SESSION_URL = (
    "https://srw.test/api/ide/thread-a/proxy/?folder=/home/agent-host/workspace"
)


def _session(shape):
    """``_valid_sandbox_thread`` in one of the shapes a Session can have.

    ``being_restored``: a wake's restore published the new Pod with
    ``restoring``; ``released_before_its_mark`` / ``released_past_its_mark``: an
    idle release is pending (Begin leaves the Session ``suspended``), its Pod
    still ``ready``; ``released_past_its_process_stage``: process zero is
    recorded; ``asleep``: what a finished release leaves; ``old_restore_marker``:
    ``ready`` with the marker, as restores before 2026-09 left it.

    The earlier stages of a restore, as their writers leave the record:
    ``woken_not_armed``: a woken Session whose workspace is still asleep;
    ``woken_armed``: the wake's ensure armed a ``restore`` creation that
    replaces the released Pod (``prepare_stateless_thread_workspace_creation``);
    ``woken_cleared``: the released Pod's runtime cleared
    (``clear_stateless_thread_workspace_runtime_for_recreation``), the creation
    claimed; ``resumed_armed``: Resume after End armed its ``restore`` creation;
    ``woken_created``: the new Pod published (``publish_stateless_thread_
    workspace_runtime``); ``first_creation``: the same stage of a Session's
    first Pod, without the marker.
    """
    thread = _valid_sandbox_thread()
    metadata = thread["metadata"]
    workspace = metadata["workspace_container"]
    released_pod = workspace["_runtime_incarnation"]
    if shape == "being_restored":
        workspace.update({"status": "restoring", "_snapshot_restore_required": True})
    elif shape in {
        "woken_not_armed",
        "woken_armed",
        "woken_cleared",
        "resumed_armed",
        "woken_created",
        "first_creation",
    }:
        restore = shape != "first_creation"
        workspace.update({"status": "suspended", "_snapshot_restore_required": True})
        if shape != "woken_not_armed":
            workspace["_runtime_creation"] = {
                "generation": "33333333-3333-4333-8333-333333333333",
                "mode": "restore" if restore else "create",
                "attempted": shape in {"woken_cleared", "woken_created"},
                "replaces_uid": released_pod if restore else None,
            }
        if shape in {"woken_cleared", "resumed_armed", "woken_created"}:
            workspace.update(
                {"status": "deleted", "pod_ip": None, "_runtime_incarnation": None}
            )
        if shape in {"woken_created", "first_creation"}:
            workspace.update(
                {
                    "status": "created",
                    "pod_ip": None,
                    "_runtime_incarnation": "55555555-5555-4555-8555-555555555555",
                    "_canvas_workspace_generation": None,
                }
            )
        if not restore:
            workspace.pop("_snapshot_restore_required")
        if shape in {"resumed_armed", "first_creation"}:
            thread["status"] = "created"
    elif shape == "asleep":
        thread["status"] = "suspended"
        workspace.update({"status": "suspended", "_snapshot_restore_required": True})
    elif shape.startswith("released_"):
        thread["status"] = "suspended"
        metadata["_stateless_workspace_retirement_pending"] = True
        metadata["_stateless_claim_retirement"] = {
            "terminal_token": 3,
            "disposition": "suspended",
            "process_stage_started": shape != "released_before_its_mark",
            "runtime_incarnation": workspace["_runtime_incarnation"],
        }
        if shape == "released_past_its_process_stage":
            workspace["status"] = "retiring_process_zero"
    elif shape == "old_restore_marker":
        workspace["_snapshot_restore_required"] = True
    else:
        assert shape == "ready"
    return thread


def _session_pod(thread):
    """The cluster's view of the Session's Pod; it enforces its credential."""
    from orchestrator.services.ide_credentials import (
        IDE_CREDENTIAL_ENV,
        ide_credential,
    )

    workspace = thread["metadata"]["workspace_container"]
    credential = ide_credential(
        namespace="agent-workspaces",
        owner_kind="session",
        owner_id=thread["id"],
        pod_name=workspace["pod_name"],
    )
    return SimpleNamespace(
        metadata=SimpleNamespace(
            name=workspace["pod_name"],
            namespace="agent-workspaces",
            uid=workspace["_runtime_incarnation"],
            deletion_timestamp=None,
            labels={
                "srw/thread-id": thread["id"],
                "app": "srw-workspace",
                "srw/component": "thread-workspace",
                "srw.io/component": "agent-workspace",
            },
        ),
        status=SimpleNamespace(
            phase="Running",
            pod_ip=workspace["pod_ip"],
            container_statuses=[SimpleNamespace(ready=True)],
        ),
        spec=SimpleNamespace(
            containers=[
                SimpleNamespace(
                    env=[SimpleNamespace(name=IDE_CREDENTIAL_ENV, value=credential)]
                )
            ]
        ),
    )


@pytest.fixture
def session_ide(monkeypatch):
    """The production proxy service over one Session row and its Pod."""
    from orchestrator.services import ide_proxy

    monkeypatch.setenv("IDE_CREDENTIAL_KEY", "test-root-key")
    monkeypatch.setenv("IDE_PROXY_BASE_URL", "https://srw.test")
    state = SimpleNamespace(thread=None)
    # Reads only: the proxy service has nothing else to call.
    db = SimpleNamespace(
        get_job=AsyncMock(return_value=None),
        get_thread=AsyncMock(side_effect=lambda _id: state.thread),
    )
    read_pod = MagicMock(side_effect=lambda **_: _session_pod(state.thread))
    service = ide_proxy.IdeProxyService()
    service.connect(
        db,
        SimpleNamespace(
            is_available=True,
            _namespace="agent-workspaces",
            _core_api=SimpleNamespace(read_namespaced_pod=read_pod),
        ),
    )
    monkeypatch.setattr(ide_proxy, "ide_proxy_service", service)
    return SimpleNamespace(state=state, db=db, read_pod=read_pod, service=service)


async def _ide_status(session_ide, thread):
    """``GET /api/persistent/threads/{thread_id}/ide`` for ``thread``."""
    from orchestrator.routers.thread_files import get_thread_ide_status

    session_ide.state.thread = thread
    return await get_thread_ide_status(
        thread["id"],
        MagicMock(),
        # A store without attributes: the GET may call nothing on it.
        dependencies=SimpleNamespace(
            store=SimpleNamespace(),
            require_thread_owner=AsyncMock(return_value=({"id": "u"}, thread)),
        ),
    )


@pytest.mark.asyncio
async def test_thread_ide_status_of_a_session_being_restored_is_restoring(
    session_ide,
):
    answer = await _ide_status(session_ide, _session("being_restored"))

    assert answer == {
        "status": "restoring",
        "code_server_url": None,
        "gitea_url": None,
    }
    # A read of the row the owner gate returned: nothing resolved or started.
    session_ide.db.get_thread.assert_not_awaited()
    session_ide.read_pod.assert_not_called()


async def _assert_restoring(session_ide, shape):
    answer = await _ide_status(session_ide, _session(shape))

    assert answer == {
        "status": "restoring",
        "code_server_url": None,
        "gitea_url": None,
    }
    session_ide.db.get_thread.assert_not_awaited()
    session_ide.read_pod.assert_not_called()


@pytest.mark.asyncio
async def test_thread_ide_status_once_a_woken_sessions_restore_is_armed_is_restoring(
    session_ide,
):
    await _assert_restoring(session_ide, "woken_armed")


@pytest.mark.asyncio
async def test_thread_ide_status_once_the_released_pod_is_cleared_is_restoring(
    session_ide,
):
    await _assert_restoring(session_ide, "woken_cleared")


@pytest.mark.asyncio
async def test_thread_ide_status_of_a_resumed_session_whose_restore_is_armed_is_restoring(
    session_ide,
):
    await _assert_restoring(session_ide, "resumed_armed")


@pytest.mark.asyncio
async def test_thread_ide_status_once_the_new_pod_is_created_is_restoring(
    session_ide,
):
    await _assert_restoring(session_ide, "woken_created")


@pytest.mark.asyncio
async def test_thread_ide_status_of_a_woken_session_whose_restore_is_not_armed_is_unavailable(
    session_ide,
):
    # The asleep shape: nothing is bringing the files back yet (V4: the IDE
    # does not start it).
    answer = await _ide_status(session_ide, _session("woken_not_armed"))

    assert answer == {
        "status": "unavailable",
        "code_server_url": None,
        "gitea_url": None,
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("shape", ["woken_not_armed", "woken_armed", "woken_cleared"])
@pytest.mark.parametrize(
    ("found", "code"),
    [
        ({}, "volume_missing"),
        (
            {"other_claim_uid": "66666666-6666-4666-8666-666666666666"},
            "volume_replaced",
        ),
    ],
)
async def test_thread_ide_status_of_a_session_whose_storage_is_gone_says_so(
    session_ide, shape, found, code
):
    released_pod = _session("ready")["metadata"]["workspace_container"][
        "_runtime_incarnation"
    ]
    thread = _session(shape)
    thread["metadata"]["workspace_container"]["restore_volume_missing"] = {
        "replaces_uid": released_pod,
        **found,
    }

    # Nothing is being restored: the wake waits until a person looks.
    assert await _ide_status(session_ide, thread) == {
        "status": "unavailable",
        "code_server_url": None,
        "code": code,
        "gitea_url": None,
    }
    session_ide.read_pod.assert_not_called()


@pytest.mark.asyncio
async def test_thread_ide_status_of_a_first_creation_is_unchanged(session_ide):
    answer = await _ide_status(session_ide, _session("first_creation"))

    assert answer == {
        "status": "unavailable",
        "code_server_url": None,
        "gitea_url": None,
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("stage", ["being_restored", "woken_armed", "woken_created"])
@pytest.mark.parametrize(
    "who", ["deleted_while_restoring", "ended", "claim_loss_hold", "pinned"]
)
async def test_thread_ide_status_of_a_restore_is_restoring_only_for_a_live_session(
    session_ide, who, stage
):
    thread = _session(stage)
    metadata = thread["metadata"]
    if who == "deleted_while_restoring":
        # A permanent Delete of a Session whose restore has not finished.
        thread["status"] = "ended"
        metadata["_stateless_workspace_retirement_pending"] = True
        metadata["_stateless_claim_retirement"] = {
            "terminal_token": 3,
            "permanent": True,
        }
    elif who == "ended":
        thread["status"] = "ended"
    elif who == "claim_loss_hold":
        metadata["_stateless_claim_loss_hold"] = {"since": "2026-12-04T00:00:00Z"}
    else:
        thread["execution_lane"] = "pinned"

    answer = await _ide_status(session_ide, thread)

    assert answer == {
        "status": "unavailable",
        "code_server_url": None,
        "gitea_url": None,
    }


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "shape", ["released_past_its_mark", "released_past_its_process_stage"]
)
async def test_thread_ide_status_of_a_session_whose_release_is_past_its_mark_is_unavailable(
    session_ide, shape
):
    answer = await _ide_status(session_ide, _session(shape))

    assert answer["status"] == "unavailable"
    assert answer["code_server_url"] is None
    session_ide.read_pod.assert_not_called()


@pytest.mark.asyncio
async def test_thread_ide_status_of_a_session_whose_release_has_not_reached_its_mark_is_unavailable(
    session_ide,
):
    # Today's answer: from Begin on the Session is ``suspended`` with a stop
    # marker, and the proxy does not serve its still-live Pod.
    answer = await _ide_status(session_ide, _session("released_before_its_mark"))

    assert answer["status"] == "unavailable"
    assert answer["code_server_url"] is None
    session_ide.read_pod.assert_not_called()


@pytest.mark.asyncio
async def test_thread_ide_status_of_an_asleep_session_is_unavailable(session_ide):
    answer = await _ide_status(session_ide, _session("asleep"))

    assert answer == {
        "status": "unavailable",
        "code_server_url": None,
        "gitea_url": None,
    }
    session_ide.read_pod.assert_not_called()


@pytest.mark.asyncio
async def test_thread_ide_status_with_an_old_restore_marker_is_still_active(
    session_ide,
):
    answer = await _ide_status(session_ide, _session("old_restore_marker"))

    assert answer == {
        "status": "active",
        "code_server_url": _LIVE_SESSION_URL,
        "source": "live_workspace",
        "gitea_url": None,
    }
    session_ide.read_pod.assert_called()


@pytest.mark.asyncio
async def test_thread_ide_status_of_a_ready_session_is_active(session_ide):
    answer = await _ide_status(session_ide, _session("ready"))

    assert answer == {
        "status": "active",
        "code_server_url": _LIVE_SESSION_URL,
        "source": "live_workspace",
        "gitea_url": None,
    }


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("shape", "view", "ide", "ssh"),
    [
        ("ready", None, "active", "live"),
        ("old_restore_marker", None, "active", "live"),
        ("being_restored", "waking", "restoring", "restoring"),
        ("woken_cleared", "waking", "restoring", "restoring"),
        ("resumed_armed", "waking", "restoring", "restoring"),
        ("woken_created", "waking", "restoring", "restoring"),
        ("woken_armed", "waking", "restoring", "suspended"),
        # The SSH admit wakes it; the resolver still reads the asleep record.
        ("woken_not_armed", "waking", "unavailable", "suspended"),
        ("first_creation", None, "unavailable", "restoring"),
        ("asleep", "suspended", "unavailable", "suspended"),
        ("released_before_its_mark", "suspended", "unavailable", "ending"),
        ("released_past_its_mark", "suspended", "unavailable", "ending"),
        ("released_past_its_process_stage", "suspended", "unavailable", "ending"),
    ],
)
async def test_the_container_view_agrees_with_the_ide_status_and_the_ssh_resolver(
    session_ide, shape, view, ide, ssh
):
    from orchestrator.services.session_workspace_view import (
        session_container_lifecycle,
    )
    from orchestrator.services.ssh_gateway_targets import resolve_workspace_state

    thread = _session(shape)

    lifecycle = session_container_lifecycle(thread)
    assert (None if lifecycle is None else lifecycle["state"]) == view
    assert resolve_workspace_state(thread, thread["metadata"]) == ssh
    assert (await _ide_status(session_ide, thread))["status"] == ide


class _EmptyUpstream:
    async def send(self, _message):
        return None

    def __aiter__(self):
        async def empty():
            if False:
                yield None

        return empty()


async def _open_the_ide(session_ide, monkeypatch, thread):
    """The browser IDE's websocket to the Session, through the production
    route and proxy service; the lease store and code-server are fakes."""
    from orchestrator.routers.ide import ide_proxy_ws
    from orchestrator.services import ide_access_lease

    session_ide.state.thread = thread
    acquire = AsyncMock(return_value="44444444-4444-4444-8444-444444444444")
    monkeypatch.setattr(ide_access_lease, "acquire_access_lease", acquire)
    monkeypatch.setattr(ide_access_lease, "close_access_lease", AsyncMock())
    monkeypatch.setattr(ide_access_lease, "prune_access_leases", AsyncMock())
    connected = []

    @asynccontextmanager
    async def connect(url, **_kwargs):
        connected.append(url)
        yield _EmptyUpstream()

    ws = MagicMock()
    ws.url.query = ""
    ws.accept = AsyncMock()
    ws.close = AsyncMock()
    ws.receive = AsyncMock(return_value={"type": "websocket.disconnect"})
    ws.send_text = AsyncMock()
    ws.send_bytes = AsyncMock()
    with (
        patch(
            "orchestrator.services.ssh_helpers.orchestrator_can_reach",
            return_value=True,
        ),
        patch("websockets.connect", side_effect=connect),
    ):
        await ide_proxy_ws(
            ws,
            thread["id"],
            "",
            dependencies=_ide_dependencies(
                session_ide.db,
                session_ide.service,
                resolve_ws_user=AsyncMock(
                    return_value={"id": "u", "is_approved": True}
                ),
                user_can_access_ide_entity=AsyncMock(return_value=True),
            ),
        )
    return ws, acquire, connected


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("shape", "close"),
    [
        ("being_restored", {"code": 4503, "reason": "IDE session not active"}),
        ("woken_armed", {"code": 4503, "reason": "IDE session not active"}),
        ("woken_cleared", {"code": 4503, "reason": "IDE session not active"}),
        ("resumed_armed", {"code": 4503, "reason": "IDE session not active"}),
        ("woken_created", {"code": 4503, "reason": "IDE session not active"}),
        (
            "released_past_its_mark",
            {"code": 4409, "reason": "Workspace lifecycle fenced"},
        ),
        (
            "released_past_its_process_stage",
            {"code": 4409, "reason": "Workspace lifecycle fenced"},
        ),
        ("asleep", {"code": 4409, "reason": "Workspace lifecycle fenced"}),
        (
            "released_before_its_mark",
            {"code": 4409, "reason": "Workspace lifecycle fenced"},
        ),
    ],
)
async def test_the_ide_websocket_takes_no_lease_on_a_session_it_does_not_serve(
    session_ide, monkeypatch, shape, close
):
    ws, acquire, connected = await _open_the_ide(
        session_ide, monkeypatch, _session(shape)
    )

    ws.accept.assert_not_awaited()
    ws.close.assert_awaited_once_with(**close)
    acquire.assert_not_awaited()
    assert connected == []
    session_ide.read_pod.assert_not_called()


@pytest.mark.asyncio
async def test_the_ide_websocket_of_a_ready_session_takes_its_lease(
    session_ide, monkeypatch
):
    ws, acquire, connected = await _open_the_ide(
        session_ide, monkeypatch, _session("ready")
    )

    ws.accept.assert_awaited_once()
    acquire.assert_awaited_once()
    assert acquire.await_args.kwargs["owner_kind"] == "thread"
    assert acquire.await_args.kwargs["owner_id"] == "thread-a"
    assert connected == ["ws://10.42.0.25:38080/"]
