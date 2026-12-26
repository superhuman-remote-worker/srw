"""The VM IDE talks to guest loopback through a pinned SSH channel."""

from contextlib import asynccontextmanager
import asyncio
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from asyncssh import (
    ChannelOpenError,
    OPEN_ADMINISTRATIVELY_PROHIBITED,
    OPEN_CONNECT_FAILED,
)
import websockets


def _proof():
    from orchestrator.services.container_provisioner import WorkspaceRuntimeAttestation

    return WorkspaceRuntimeAttestation(
        backing_id="k8s-vmi:" + str(uuid4()),
        workspace_generation=str(uuid4()),
        runtime_incarnation=str(uuid4()),
        ssh_host_key_fingerprint="SHA256:" + "a" * 43,
        host="10.42.0.7",
        pod_ip="10.42.0.7",
        port=22,
        vm_uid=str(uuid4()),
        launcher_pod_uid=str(uuid4()),
        vmi_uid=str(uuid4()),
        rootdisk_pvc_uid=str(uuid4()),
    )


class _Writer:
    def __init__(self):
        self.data = b""
        self.closed = False

    def write(self, data):
        self.data += data

    async def drain(self):
        pass

    def close(self):
        self.closed = True

    async def wait_closed(self):
        pass


class _Reader:
    def __init__(self, payload):
        self.payload = payload

    async def read(self, amount):
        value, self.payload = self.payload[:amount], self.payload[amount:]
        return value


class _Pool:
    def __init__(self, connection):
        self.connection = connection
        self.targets = []
        self.invalidated = []

    async def invalidate(self, target):
        self.invalidated.append(target)

    @asynccontextmanager
    async def checkout(self, *, target, key_path):
        self.targets.append((target, key_path))
        yield self.connection


def _health_response(status: str, *, code: int = 200) -> bytes:
    body = ('{"status":"' + status + '","lastHeartbeat":0}').encode()
    return (
        f"HTTP/1.1 {code} {'OK' if code == 200 else 'Unavailable'}\r\n"
        f"Content-Length: {len(body)}\r\n\r\n"
    ).encode() + body


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("response", "expected"),
    [
        (_health_response("alive"), True),
        (_health_response("expired"), True),
        (_health_response("unknown"), False),
        (_health_response("expired", code=503), False),
        (b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nfalse", False),
        (b'HTTP/1.1 200 OK\r\nContent-Length: 19\r\n\r\n{"status":"alive"}x', False),
    ],
)
async def test_health_requires_200_with_known_code_server_status(response, expected):
    from orchestrator.services.vm_ide_transport import _probe_code_server

    connection = SimpleNamespace(
        open_connection=AsyncMock(return_value=(_Reader(response), _Writer()))
    )
    assert await _probe_code_server(connection) is expected


@pytest.mark.asyncio
async def test_cold_start_waits_for_loopback_and_accepts_expired_idle_heartbeat():
    from orchestrator.services.vm_ide_transport import VMIDETransport

    proof = _proof()
    connection = SimpleNamespace(
        run=AsyncMock(return_value=SimpleNamespace(exit_status=0)),
        open_connection=AsyncMock(
            side_effect=[
                ChannelOpenError(OPEN_CONNECT_FAILED, "Connection refused"),
                (_Reader(_health_response("expired")), _Writer()),
            ]
        ),
    )
    provisioner = SimpleNamespace(
        attest_workspace_runtime=AsyncMock(return_value=proof)
    )
    transport = VMIDETransport(
        provisioner, pool=_Pool(connection), key_path="/private/guest-key"
    )
    assert (
        await transport.start_and_probe(
            "job-1",
            owner_kind="job",
            expected_generation=proof.workspace_generation,
            expected_vm_uid=proof.vm_uid,
        )
        == proof
    )
    connection.run.assert_awaited_once()
    assert connection.open_connection.await_count == 2
    assert provisioner.attest_workspace_runtime.await_count >= 4


@pytest.mark.asyncio
async def test_cold_start_that_is_not_ready_in_time_says_it_is_starting(monkeypatch):
    import orchestrator.services.vm_ide_transport as module

    monkeypatch.setattr(module, "IDE_STARTUP_TIMEOUT_SECONDS", 0.03, raising=False)
    monkeypatch.setattr(module, "IDE_STARTUP_RETRY_SECONDS", 0.01, raising=False)
    proof = _proof()
    connection = SimpleNamespace(
        run=AsyncMock(return_value=SimpleNamespace(exit_status=0)),
        open_connection=AsyncMock(
            side_effect=ChannelOpenError(OPEN_CONNECT_FAILED, "Connection refused")
        ),
    )
    transport = module.VMIDETransport(
        SimpleNamespace(attest_workspace_runtime=AsyncMock(return_value=proof)),
        pool=_Pool(connection),
        key_path="/private/guest-key",
    )
    with pytest.raises(module.VMIDEUnavailable, match="ide_service_starting"):
        await transport.start_and_probe(
            "job-1",
            owner_kind="job",
            expected_generation=proof.workspace_generation,
            expected_vm_uid=proof.vm_uid,
        )
    connection.run.assert_awaited_once()
    assert connection.open_connection.await_count >= 2


@pytest.mark.asyncio
async def test_cold_start_refusal_stops_when_exact_runtime_changes():
    from orchestrator.services.vm_ide_transport import VMIDETransport, VMIDEUnavailable

    proof = _proof()
    successor = replace(proof, launcher_pod_uid=str(uuid4()))
    attest = AsyncMock(side_effect=[proof, proof, proof, successor])
    connection = SimpleNamespace(
        run=AsyncMock(return_value=SimpleNamespace(exit_status=0)),
        open_connection=AsyncMock(
            side_effect=ChannelOpenError(OPEN_CONNECT_FAILED, "Connection refused")
        ),
    )
    transport = VMIDETransport(
        SimpleNamespace(attest_workspace_runtime=attest),
        pool=_Pool(connection),
        key_path="/private/guest-key",
    )
    with pytest.raises(VMIDEUnavailable, match="ide_runtime_changed"):
        await transport.start_and_probe(
            "job-1",
            owner_kind="job",
            expected_generation=proof.workspace_generation,
            expected_vm_uid=proof.vm_uid,
        )
    assert connection.open_connection.await_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "channel_error",
    [
        ChannelOpenError(OPEN_ADMINISTRATIVELY_PROHIBITED, "prohibited"),
        PermissionError("denied"),
    ],
)
async def test_cold_start_never_retries_hard_channel_error(channel_error):
    from orchestrator.services.vm_ide_transport import VMIDETransport, VMIDEUnavailable

    proof = _proof()
    connection = SimpleNamespace(
        run=AsyncMock(return_value=SimpleNamespace(exit_status=0)),
        open_connection=AsyncMock(side_effect=channel_error),
    )
    transport = VMIDETransport(
        SimpleNamespace(attest_workspace_runtime=AsyncMock(return_value=proof)),
        pool=_Pool(connection),
        key_path="/private/guest-key",
    )
    with pytest.raises(VMIDEUnavailable, match="ide_guest_transport_unavailable"):
        await transport.start_and_probe(
            "job-1",
            owner_kind="job",
            expected_generation=proof.workspace_generation,
            expected_vm_uid=proof.vm_uid,
        )
    connection.open_connection.assert_awaited_once()


@pytest.mark.asyncio
async def test_cold_start_cancellation_does_not_retry_or_turn_into_unavailable():
    from orchestrator.services.vm_ide_transport import VMIDETransport

    proof = _proof()
    connection = SimpleNamespace(
        run=AsyncMock(return_value=SimpleNamespace(exit_status=0)),
        open_connection=AsyncMock(side_effect=asyncio.CancelledError),
    )
    transport = VMIDETransport(
        SimpleNamespace(attest_workspace_runtime=AsyncMock(return_value=proof)),
        pool=_Pool(connection),
        key_path="/private/guest-key",
    )
    with pytest.raises(asyncio.CancelledError):
        await transport.start_and_probe(
            "job-1",
            owner_kind="job",
            expected_generation=proof.workspace_generation,
            expected_vm_uid=proof.vm_uid,
        )
    connection.open_connection.assert_awaited_once()


@pytest.mark.asyncio
async def test_start_probes_guest_loopback_only_after_pinned_current_runtime():
    from orchestrator.services.vm_ide_transport import VMIDETransport

    proof = _proof()
    writer = _Writer()
    connection = SimpleNamespace(
        run=AsyncMock(return_value=SimpleNamespace(exit_status=0)),
        open_connection=AsyncMock(
            return_value=(
                _Reader(
                    b'HTTP/1.1 200 OK\r\nContent-Length: 18\r\n\r\n{"status":"alive"}'
                ),
                writer,
            )
        ),
    )
    provisioner = SimpleNamespace(
        attest_workspace_runtime=AsyncMock(return_value=proof)
    )
    pool = _Pool(connection)
    transport = VMIDETransport(provisioner, pool=pool, key_path="/private/guest-key")
    assert (
        await transport.start_and_probe(
            "job-1",
            owner_kind="job",
            expected_generation=proof.workspace_generation,
            expected_vm_uid=proof.vm_uid,
        )
        == proof
    )
    connection.run.assert_awaited_once_with(
        "systemctl --user start srw-code-server-user.service",
        check=False,
    )
    connection.open_connection.assert_awaited_once_with("127.0.0.1", 8080)
    assert b"GET /healthz HTTP/1.1" in writer.data
    assert writer.closed
    assert pool.targets[0][0].fingerprint == proof.ssh_host_key_fingerprint

    connection.open_connection.reset_mock()
    connection.open_connection.return_value = (
        _Reader(_health_response("expired")),
        _Writer(),
    )
    connection.run.reset_mock()
    assert (
        await transport.probe(
            "job-1",
            owner_kind="job",
            expected_generation=proof.workspace_generation,
            expected_vm_uid=proof.vm_uid,
        )
        == proof
    )
    connection.run.assert_not_awaited()


@pytest.mark.asyncio
async def test_changed_attestation_and_missing_older_image_unit_refuse():
    from orchestrator.services.vm_ide_transport import VMIDETransport, VMIDEUnavailable

    proof = _proof()
    connection = SimpleNamespace(
        run=AsyncMock(return_value=SimpleNamespace(exit_status=1)),
        open_connection=AsyncMock(),
    )
    provisioner = SimpleNamespace(
        attest_workspace_runtime=AsyncMock(return_value=proof)
    )
    transport = VMIDETransport(
        provisioner, pool=_Pool(connection), key_path="/private/key"
    )
    with pytest.raises(VMIDEUnavailable, match="ide_guest_unit_unavailable"):
        await transport.start_and_probe(
            "job-1",
            owner_kind="job",
            expected_generation=proof.workspace_generation,
            expected_vm_uid=proof.vm_uid,
        )
    connection.open_connection.assert_not_awaited()

    provisioner.attest_workspace_runtime = AsyncMock(
        side_effect=[proof, replace(proof, vm_uid=str(uuid4()))],
    )
    connection.run.reset_mock()
    with pytest.raises(VMIDEUnavailable, match="ide_runtime_changed"):
        await transport.start_and_probe(
            "job-1",
            owner_kind="job",
            expected_generation=proof.workspace_generation,
            expected_vm_uid=proof.vm_uid,
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("owner_kind", ["job", "thread"])
@pytest.mark.parametrize("changed", ["vm_uid", "workspace_generation"])
async def test_start_never_runs_guest_unit_for_a_successor_of_the_admitted_lease(
    owner_kind,
    changed,
):
    from orchestrator.services.vm_ide_transport import VMIDETransport, VMIDEUnavailable

    admitted = _proof()
    successor = replace(admitted, **{changed: str(uuid4())})
    connection = SimpleNamespace(run=AsyncMock(), open_connection=AsyncMock())
    provisioner = SimpleNamespace(
        attest_workspace_runtime=AsyncMock(return_value=successor)
    )
    transport = VMIDETransport(
        provisioner, pool=_Pool(connection), key_path="/private/key"
    )
    with pytest.raises(VMIDEUnavailable, match="ide_runtime_changed"):
        await transport.start_and_probe(
            "owner-1",
            owner_kind=owner_kind,
            expected_generation=admitted.workspace_generation,
            expected_vm_uid=admitted.vm_uid,
        )
    connection.run.assert_not_awaited()
    connection.open_connection.assert_not_awaited()
    with pytest.raises(VMIDEUnavailable, match="ide_runtime_changed"):
        await transport.probe(
            "owner-1",
            owner_kind=owner_kind,
            expected_generation=admitted.workspace_generation,
            expected_vm_uid=admitted.vm_uid,
        )
    connection.run.assert_not_awaited()


@pytest.mark.asyncio
async def test_http_bytes_only_enter_exact_guest_loopback_after_recheck():
    from orchestrator.services.ide_proxy import IdeProxyTarget
    from orchestrator.services.vm_ide_transport import VMIDETransport, VMIDEUnavailable

    proof = _proof()
    target = IdeProxyTarget(
        entity_id="job-1",
        owner_kind="job",
        backend="vm",
        scope="vm",
        host=proof.host,
        port=proof.port,
        identity=(
            proof.workspace_generation,
            proof.vm_uid,
            proof.vmi_uid,
            proof.launcher_pod_uid,
            proof.rootdisk_pvc_uid,
            proof.ssh_host_key_fingerprint,
        ),
    )
    writer = _Writer()
    connection = SimpleNamespace(
        open_connection=AsyncMock(
            return_value=(
                _Reader(
                    b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\n"
                    b"Content-Length: 4\r\n\r\nbody"
                ),
                writer,
            )
        )
    )
    provisioner = SimpleNamespace(
        attest_workspace_runtime=AsyncMock(return_value=proof)
    )
    transport = VMIDETransport(
        provisioner, pool=_Pool(connection), key_path="/private/key"
    )
    response = await transport.request_http(
        target,
        method="GET",
        url="http://127.0.0.1:8080/workspace?folder=src",
        headers={"accept": "text/plain", "host": "untrusted.example"},
    )
    assert response.status_code == 200 and response.body == b"body"
    assert b"GET /workspace?folder=src HTTP/1.1" in writer.data
    assert b"host: 127.0.0.1:8080" in writer.data
    assert b"untrusted.example" not in writer.data

    provisioner.attest_workspace_runtime = AsyncMock(
        side_effect=[proof, replace(proof, launcher_pod_uid=str(uuid4()))],
    )
    writer = _Writer()
    connection.open_connection.return_value = (_Reader(b""), writer)
    with pytest.raises(VMIDEUnavailable, match="ide_runtime_changed"):
        await transport.request_http(
            target, method="GET", url="http://127.0.0.1:8080/", headers={}
        )
    assert writer.data == b""


@pytest.mark.asyncio
async def test_direct_channel_websocket_upgrades_and_relays_frames():
    from orchestrator.services.ide_proxy import IdeProxyTarget
    from orchestrator.services.vm_ide_transport import VMIDETransport

    async def echo(socket):
        async for message in socket:
            await socket.send(message)

    proof = _proof()
    target = IdeProxyTarget(
        entity_id="job-1",
        owner_kind="job",
        backend="vm",
        scope="vm",
        host=proof.host,
        port=proof.port,
        identity=(
            proof.workspace_generation,
            proof.vm_uid,
            proof.vmi_uid,
            proof.launcher_pod_uid,
            proof.rootdisk_pvc_uid,
            proof.ssh_host_key_fingerprint,
        ),
    )
    async with websockets.serve(echo, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]

        async def open_channel(host, destination):
            assert host == "127.0.0.1" and destination == 8080
            return await asyncio.open_connection("127.0.0.1", port)

        connection = SimpleNamespace(open_connection=open_channel)
        provisioner = SimpleNamespace(
            attest_workspace_runtime=AsyncMock(return_value=proof)
        )
        transport = VMIDETransport(
            provisioner, pool=_Pool(connection), key_path="/private/key"
        )
        async with transport.open_websocket(target, path="/vscode") as channel:
            await channel.send("hello")
            assert await asyncio.wait_for(channel.recv(), timeout=5) == "hello"
            await channel.send(b"\x00\x01")
            assert await asyncio.wait_for(channel.recv(), timeout=5) == b"\x00\x01"


@pytest.mark.asyncio
async def test_websocket_recv_keeps_all_frames_from_one_protocol_read():
    from websockets.client import ClientProtocol
    from websockets.frames import Frame, Opcode
    from websockets.protocol import State
    from websockets.uri import parse_uri

    from orchestrator.services.vm_ide_transport import VMIDEWebSocket

    protocol = ClientProtocol(parse_uri("ws://127.0.0.1:8080/vscode"), state=State.OPEN)
    protocol.receive_data(
        Frame(Opcode.TEXT, b"fir", fin=False).serialize(mask=False)
        + Frame(Opcode.CONT, b"st").serialize(mask=False)
        + Frame(Opcode.BINARY, b"\x00\x01").serialize(mask=False)
    )
    reader = SimpleNamespace(read=AsyncMock(side_effect=AssertionError("lost frame")))
    channel = VMIDEWebSocket(reader, _Writer(), protocol)
    assert await channel.recv() == "first"
    assert await channel.recv() == b"\x00\x01"
    reader.read.assert_not_awaited()


@pytest.mark.asyncio
async def test_websocket_handshake_keeps_immediate_coalesced_server_frames():
    from websockets.frames import Frame, Opcode
    from websockets.server import ServerProtocol

    from orchestrator.services.ide_proxy import IdeProxyTarget
    from orchestrator.services.vm_ide_transport import VMIDETransport

    class HandshakeReader:
        def __init__(self, writer):
            self.writer = writer
            self.reads = 0
            self.handshake_length = 0

        async def read(self, amount):
            self.reads += 1
            if self.reads != 1:
                raise AssertionError("server frames were lost during handshake")
            self.handshake_length = len(self.writer.data)
            server = ServerProtocol()
            server.receive_data(self.writer.data)
            (request,) = server.events_received()
            server.send_response(server.accept(request))
            return (
                b"".join(server.data_to_send())
                + Frame(Opcode.PING, b"probe").serialize(mask=False)
                + Frame(Opcode.TEXT, b"welcome").serialize(mask=False)
                + Frame(Opcode.TEXT, b"ready").serialize(mask=False)
            )

    proof = _proof()
    target = IdeProxyTarget(
        entity_id="job-1",
        owner_kind="job",
        backend="vm",
        scope="vm",
        host=proof.host,
        port=proof.port,
        identity=(
            proof.workspace_generation,
            proof.vm_uid,
            proof.vmi_uid,
            proof.launcher_pod_uid,
            proof.rootdisk_pvc_uid,
            proof.ssh_host_key_fingerprint,
        ),
    )
    writer = _Writer()
    reader = HandshakeReader(writer)
    connection = SimpleNamespace(
        open_connection=AsyncMock(return_value=(reader, writer))
    )
    provisioner = SimpleNamespace(
        attest_workspace_runtime=AsyncMock(return_value=proof)
    )
    transport = VMIDETransport(
        provisioner, pool=_Pool(connection), key_path="/private/key"
    )
    async with transport.open_websocket(target, path="/vscode") as channel:
        pong = writer.data[reader.handshake_length :]
        assert len(pong) >= 2 and pong[0] & 0x0F == Opcode.PONG
        assert pong[1] & 0x80  # Client frames are masked.
        assert await channel.recv() == "welcome"
        assert await channel.recv() == "ready"
    assert reader.reads == 1


@pytest.mark.asyncio
async def test_status_distinguishes_stopped_loopback_from_ssh_failure_without_starting():
    from orchestrator.services.vm_ide_transport import VMIDETransport, VMIDEUnavailable

    proof = _proof()
    connection = SimpleNamespace(
        run=AsyncMock(),
        open_connection=AsyncMock(
            side_effect=ChannelOpenError(OPEN_CONNECT_FAILED, "Connection refused")
        ),
    )
    transport = VMIDETransport(
        SimpleNamespace(attest_workspace_runtime=AsyncMock(return_value=proof)),
        pool=_Pool(connection),
        key_path="/private/key",
    )
    with pytest.raises(VMIDEUnavailable, match="ide_service_not_started"):
        await transport.probe(
            "job-1",
            owner_kind="job",
            expected_generation=proof.workspace_generation,
            expected_vm_uid=proof.vm_uid,
        )
    connection.run.assert_not_awaited()
    connection.open_connection.side_effect = ChannelOpenError(
        OPEN_ADMINISTRATIVELY_PROHIBITED, "Denied"
    )
    with pytest.raises(VMIDEUnavailable, match="ide_guest_transport_unavailable"):
        await transport.probe(
            "job-1",
            owner_kind="job",
            expected_generation=proof.workspace_generation,
            expected_vm_uid=proof.vm_uid,
        )
    connection.run.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_hung_start_command_ends_and_retires_its_transport(monkeypatch):
    """The start holds the sleep and Cancel: a hung guest must not keep it."""
    import orchestrator.services.vm_ide_transport as module

    monkeypatch.setattr(
        module, "IDE_START_COMMAND_TIMEOUT_SECONDS", 0.02, raising=False
    )
    proof = _proof()

    async def hang(*args, **kwargs):
        await asyncio.sleep(2)

    connection = SimpleNamespace(run=hang, open_connection=AsyncMock())
    pool = _Pool(connection)
    transport = module.VMIDETransport(
        SimpleNamespace(attest_workspace_runtime=AsyncMock(return_value=proof)),
        pool=pool,
        key_path="/private/guest-key",
    )
    with pytest.raises(module.VMIDEUnavailable, match="ide_start_timed_out"):
        await asyncio.wait_for(
            transport.start_and_probe(
                "job-1",
                owner_kind="job",
                expected_generation=proof.workspace_generation,
                expected_vm_uid=proof.vm_uid,
            ),
            0.5,
        )
    connection.open_connection.assert_not_awaited()
    assert pool.invalidated == [pool.targets[0][0]]


@pytest.mark.asyncio
@pytest.mark.parametrize("call", ("start_and_probe", "probe"))
@pytest.mark.parametrize("silent", ("channel", "answer", "close"))
async def test_a_guest_that_stops_answering_ends_every_probe(monkeypatch, call, silent):
    import orchestrator.services.canvas_ssh as ssh
    import orchestrator.services.vm_ide_transport as module

    monkeypatch.setattr(module, "IDE_STARTUP_TIMEOUT_SECONDS", 0.2)
    monkeypatch.setattr(ssh, "DEFAULT_SSH_CLOSE_TIMEOUT_SECONDS", 0.02)
    proof = _proof()

    async def hang(*args, **kwargs):
        await asyncio.sleep(2)

    reader, writer = _Reader(_health_response("alive")), _Writer()
    if silent == "answer":
        reader.read = hang
    if silent != "channel":
        writer.wait_closed = hang
    connection = SimpleNamespace(
        run=AsyncMock(return_value=SimpleNamespace(exit_status=0)),
        open_connection=(
            hang if silent == "channel" else AsyncMock(return_value=(reader, writer))
        ),
    )
    transport = module.VMIDETransport(
        SimpleNamespace(attest_workspace_runtime=AsyncMock(return_value=proof)),
        pool=_Pool(connection),
        key_path="/private/guest-key",
    )
    asked = getattr(transport, call)(
        "job-1",
        owner_kind="job",
        expected_generation=proof.workspace_generation,
        expected_vm_uid=proof.vm_uid,
    )
    if silent == "close":
        # The answer was there; only the goodbye is missing.
        assert await asyncio.wait_for(asked, 0.5) == proof
        return
    with pytest.raises(module.VMIDEUnavailable):
        await asyncio.wait_for(asked, 0.5)
