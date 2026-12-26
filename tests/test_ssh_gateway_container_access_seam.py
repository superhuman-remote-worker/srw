"""The gateway's container access through the REAL client: one seam test.

Every other gateway test hands ``GatewayContext`` a fake ``container_admit``
that returns the client's parsed answer. Here the context is wired exactly as
``ssh_gateway._build_app`` wires it (``functools.partial(container_access,
config, signer, action=...)``) and only the HTTP transport is a fake: it
answers with the JSON and the status codes ``POST
/api/internal/ssh-container-access/{action}`` sends. The Critical Task 6's
first review missed lived in this seam (what the client returns for each
answer, and what the connection does with it).
"""

import asyncio
import functools
from types import SimpleNamespace

import asyncssh
import pytest

import orchestrator.services.ssh_gateway_client as client_module
import orchestrator.services.ssh_gateway_server as server_module
from orchestrator.services.ssh_gateway_client import (
    REFUSAL_MESSAGES,
    TargetUnavailable,
    container_access,
)
from orchestrator.services.ssh_gateway_server import GatewaySSHServer
from tests.test_ssh_gateway_server import (
    CLIENT_IP,
    FakeProcess,
    FakeUpstream,
    _authenticated,
    _context,
    _drain_background_tasks,
    _limiter,
    _resolving,
    _target,
)

LEASE = "6f9619ff-8b86-4011-b42d-00cf4fc964ff"
BINDING = "b" * 64
OTHER_BINDING = "c" * 64
CONFIG = SimpleNamespace(
    orchestrator_url="http://orchestrator.test",
    orchestrator_request_timeout=5.0,
    internal_key="internal-key",
)


def _ready(binding=BINDING):
    return 200, {"state": "ready", "lease_id": LEASE, "binding": binding}


class Response:
    def __init__(self, status_code, payload):
        self.status_code = status_code
        self._payload = payload

    def json(self):
        return self._payload


class Orchestrator:
    """The route, as the gateway's HTTP client sees it: one queue of
    ``(status, json)`` answers per action, every request recorded."""

    def __init__(self, *, admit=(), renew=(), close=()):
        self.answers = {
            "admit": list(admit),
            "renew": list(renew),
            "close": list(close),
        }
        self.requests: list[tuple[str, dict]] = []

    async def post(self, url, headers, json, timeout):
        action = url.rsplit("/", 1)[1]
        assert url == (
            f"{CONFIG.orchestrator_url}/api/internal/ssh-container-access/{action}"
        )
        assert headers == {"X-Internal-Key": CONFIG.internal_key}
        assert set(json) == {"proof"}
        self.requests.append((action, json))
        queue = self.answers[action]
        if queue:
            answer = queue.pop(0)
        elif action == "renew":
            answer = (200, {"renewed": True})
        elif action == "close":
            answer = (200, {"closed": True})
        else:
            raise AssertionError("an admit nobody expected")
        if isinstance(answer, Exception):
            raise answer
        return Response(*answer)

    def actions(self):
        return [action for action, _ in self.requests]


@pytest.fixture
def orchestrator(monkeypatch):
    monkeypatch.setattr(server_module, "VM_RENEW_INTERVAL_SECONDS", 0.01)
    holder = SimpleNamespace(value=None)

    async def post(url, headers, json, timeout):
        return await holder.value.post(url, headers, json, timeout)

    monkeypatch.setattr(client_module, "_http_post", post)

    def answering(**answers):
        holder.value = Orchestrator(**answers)
        return holder.value

    return answering


def _wired_context(resolve):
    """The context ``ssh_gateway._build_app`` builds, around a fake resolver."""
    signer = asyncssh.generate_private_key("ssh-ed25519")
    return _context(
        limiter=_limiter(),
        resolve=resolve,
        container_admit=functools.partial(
            container_access, CONFIG, signer, action="admit"
        ),
        container_renew=functools.partial(
            container_access, CONFIG, signer, action="renew"
        ),
        container_close=functools.partial(
            container_access, CONFIG, signer, action="close"
        ),
    )


async def _signed_in(resolve) -> GatewaySSHServer:
    server = _authenticated(GatewaySSHServer(_wired_context(resolve), CLIENT_IP))
    await server.auth_completed()
    return server


async def _until(condition, *, timeout=5.0):
    async with asyncio.timeout(timeout):
        while not condition():
            await asyncio.sleep(0.01)


async def _served(server):
    """Attach and give the connection an upstream, as a first channel does."""
    target = await server._attached_target()
    server._upstream_conn = FakeUpstream()
    return target


@pytest.mark.asyncio
async def test_live_is_served_without_a_lease_and_nothing_more_is_asked(
    orchestrator,
):
    route = orchestrator(admit=[(200, {"state": "live"})])
    server = await _signed_in(_resolving(_target()))

    target = await _served(server)
    await asyncio.sleep(0.05)

    assert target == _target()
    assert target.lease_id is None
    assert route.actions() == ["admit"]
    assert server._container_renew_task is None
    server.connection_lost(None)
    await _drain_background_tasks()
    assert route.actions() == ["admit"]


@pytest.mark.asyncio
async def test_ready_is_served_with_its_lease_renewed_and_closed(orchestrator):
    route = orchestrator(admit=[_ready()])
    server = await _signed_in(_resolving(_target()))

    target = await _served(server)
    await _until(lambda: route.actions().count("renew") >= 2)

    assert (target.lease_id, target.binding) == (LEASE, BINDING)
    assert route.actions()[:3] == ["admit", "renew", "renew"]
    upstream = server._upstream_conn
    server.connection_lost(None)
    await _drain_background_tasks()
    await _until(lambda: "close" in route.actions())
    assert route.actions().count("close") == 1
    assert upstream.closed is True


@pytest.mark.asyncio
async def test_waking_is_refused_with_its_text_and_exit_status(orchestrator):
    route = orchestrator(admit=[(200, {"state": "waking"})])
    server = await _signed_in(_resolving(TargetUnavailable("suspended")))
    process = FakeProcess()

    await server._session_factory(process)

    message, code = REFUSAL_MESSAGES["waking"]
    assert (message, code) == ("workspace is waking - reconnect in a moment", 75)
    assert process.stderr_text == f"srw: {message}\n"
    assert process.exit_code == 75
    assert route.actions() == ["admit"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("state", "text"),
    [
        (
            "volume_missing",
            "the storage of this workspace is gone, so it can't start",
        ),
        (
            "volume_replaced",
            "the storage of this workspace was replaced - ask an administrator "
            "before you delete it",
        ),
    ],
)
async def test_a_missing_volume_is_refused_with_its_text_and_no_retry(
    orchestrator, state, text
):
    route = orchestrator(admit=[(200, {"state": state})])
    server = await _signed_in(_resolving(TargetUnavailable("suspended")))
    process = FakeProcess()

    await server._session_factory(process)

    assert process.stderr_text == f"srw: {text}\n"
    assert process.exit_code == 69
    assert route.actions() == ["admit"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "first",
    [(404, {"detail": "No such workspace"}), (503, {"detail": "unavailable"})],
    ids=["404", "5xx"],
)
async def test_a_first_admit_that_fails_serves_the_target_and_asks_again(
    orchestrator, first
):
    route = orchestrator(admit=[first, first, _ready()])
    server = await _signed_in(_resolving(_target()))

    target = await _served(server)
    assert target.lease_id is None
    await _until(lambda: "renew" in route.actions())

    # Served throughout; the third admit's lease is adopted and renewed.
    assert route.actions()[:4] == ["admit", "admit", "admit", "renew"]
    assert server._container_lease.binding == BINDING
    assert server._container_lease_missing is False
    assert server._upstream_conn.closed is False
    server.connection_lost(None)
    await _drain_background_tasks()


@pytest.mark.asyncio
async def test_a_lease_that_ran_out_is_asked_for_again_and_kept_on_the_same_binding(
    orchestrator,
):
    """The orchestrator was away longer than the lease's 120 s: the first
    renew afterwards answers ``renewed: false``. The Pod is the same one, so
    the admit answers ``ready`` with the same binding: the connection keeps
    its upstream and renews the new lease."""
    route = orchestrator(
        admit=[_ready(), _ready()],
        renew=[(200, {"renewed": False})],
    )
    server = await _signed_in(_resolving(_target()))
    await _served(server)
    upstream = server._upstream_conn

    await _until(lambda: route.actions().count("renew") >= 2)

    assert route.actions()[:4] == ["admit", "renew", "admit", "renew"]
    assert upstream.closed is False
    assert server._upstream_conn is upstream
    assert server._container_access_closed is False
    assert server._container_lease.binding == BINDING
    server.connection_lost(None)
    await _drain_background_tasks()


@pytest.mark.asyncio
async def test_a_lease_that_ran_out_on_a_replaced_workspace_cuts_the_connection(
    orchestrator,
):
    """After ``renewed: false`` the admit answers ``ready`` with ANOTHER
    binding: the workspace is not the one this connection was given, so its
    upstream is closed and the lease just granted is given back."""
    route = orchestrator(
        admit=[_ready(), _ready(OTHER_BINDING)],
        renew=[(200, {"renewed": False})],
    )
    server = await _signed_in(_resolving(_target()))
    await _served(server)
    upstream = server._upstream_conn

    await _until(lambda: "close" in route.actions())
    await _drain_background_tasks()

    assert route.actions() == ["admit", "renew", "admit", "close"]
    assert upstream.closed is True
    assert server._upstream_conn is None
    with pytest.raises(TargetUnavailable) as refused:
        await server._upstream()
    assert refused.value.state == "stale_binding"
    await asyncio.sleep(0.05)
    assert route.actions() == ["admit", "renew", "admit", "close"]
    server.connection_lost(None)
    await _drain_background_tasks()
