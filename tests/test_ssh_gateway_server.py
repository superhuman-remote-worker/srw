"""Tests for the SSH gateway's server callbacks.

Three properties here are *carries*: they are correct only because this
module calls something a sibling module built and nothing else ever does.
Each has a negative control recorded in its docstring, and each was
confirmed to fail when its single line of wiring is removed:

1. ``validate_public_key`` narrows the presented key's own signature
   algorithms. ``signature_algs`` is advisory on asyncssh's server side --
   ``SSHKey.verify()`` gates on the KEY's ``all_sig_algorithms``
   (``public_key.py:587``) -- so without the narrowing call an RSA user key
   authenticates with SHA-1 ``ssh-rsa``.
2. ``auth_completed`` bumps ``last_used_at`` over HTTP. Without it the
   column never moves and the stolen-key signal it exists for is dead.
3. ``session_requested``/channel close charge and release the limiter's
   per-connection channel cap. Without it a client opens 300 channels on
   one connection and exhausts the workspace sshd's ``MaxSessions 16``.

``GatewayContext``'s callables are pre-bound to the config (Task 8 builds
them with ``functools.partial``), which is why the fakes below take no
config argument -- matching the brief's own ``_resolver(handle,
fingerprint)`` shape.
"""

import asyncio
import inspect

import asyncssh
import pytest
from asyncssh.constants import OPEN_ADMINISTRATIVELY_PROHIBITED
from asyncssh.sftp import MIN_SFTP_VERSION

import orchestrator.services.ssh_gateway_server as mod
from orchestrator.services.ssh_gateway_client import (
    REFUSAL_MESSAGES,
    SshTarget,
    TargetDenied,
    TargetUnavailable,
)
from orchestrator.services.ssh_gateway_limits import GatewayLimiter
from orchestrator.services.ssh_gateway_server import (
    GatewayContext,
    GatewaySSHServer,
    clamp_direct_tcpip,
)

HANDLE = "s-7f3a91c2"
CLIENT_IP = "203.0.113.9"


class FakeCa:
    """Stands in for ``SshUserCa``. Present in every context below because
    ``ca`` is a REQUIRED field once the upstream dial exists -- a context
    without one refuses every channel as misconfigured, which would make
    these tests fail for the wrong reason."""

    def mint(self, principal, **kwargs):
        return object(), object()


def _context(**overrides) -> GatewayContext:
    base = dict(
        config=None,
        ca=FakeCa(),
        limiter=None,
        resolve=None,
        record_attach=None,
        close_attach=None,
    )
    base.update(overrides)
    return GatewayContext(**base)


def _limiter(**overrides) -> GatewayLimiter:
    base = dict(
        max_preauth_connections=64,
        preauth_rate_per_minute=60,
        max_channels_per_connection=3,
        max_attachments_per_workspace=2,
    )
    base.update(overrides)
    return GatewayLimiter(**base)


def _target(**overrides) -> SshTarget:
    base = dict(
        thread_id="t1",
        user_id="u1",
        pod_ip="workspace-t1.ns.svc.cluster.local",
        pod_port=22,
        host_key_fingerprint="SHA256:host",
        state="live",
        execution_lane="stateless",
        no_boot_watchdog=True,
    )
    base.update(overrides)
    return SshTarget(**base)


class FakeProcess:
    """The shape ``_session_factory`` reads off an asyncssh SSHServerProcess.

    Only ``subsystem`` (for the audit channel-type record), ``stderr.write``
    and ``exit`` are touched on a refusal path, which is all this task's
    ``_upstream`` can reach -- the real dial lands with Task 7.
    """

    def __init__(self, subsystem=None):
        self.subsystem = subsystem
        self.command = None
        self.stderr = self
        self.written = []
        self.exit_code = None

    def write(self, data):
        self.written.append(data)

    def exit(self, code):
        self.exit_code = code

    @property
    def stderr_text(self) -> str:
        return b"".join(self.written).decode()


def _authenticated(server: GatewaySSHServer, fingerprint="SHA256:abc"):
    """Put a server into the state auth_completed leaves it in."""
    server.handle = HANDLE
    server.presented_fingerprint = fingerprint
    return server


async def _drain_background_tasks() -> None:
    """``connection_lost`` is a synchronous asyncssh callback, so the audit
    close it needs is scheduled rather than awaited. Awaiting the scheduled
    task is what makes these assertions deterministic instead of
    sleep-and-hope."""
    pending = [task for task in list(mod._BACKGROUND_TASKS) if not task.done()]
    if pending:
        await asyncio.gather(*pending, return_exceptions=True)


@pytest.mark.asyncio
async def test_vm_lease_only_after_auth_completed_and_closed_with_connection():
    calls = []
    target = _target(backend="vm", lease_id="lease", binding="a" * 64)

    async def resolver(*_):
        raise TargetUnavailable("vm_unsupported")

    async def admit(**kwargs):
        calls.append(("admit", kwargs))
        return target

    async def close(**kwargs):
        calls.append(("close", kwargs))
        return True

    server = _authenticated(
        GatewaySSHServer(
            _context(
                limiter=_limiter(),
                resolve=resolver,
                vm_admit=admit,
                vm_close=close,
            ),
            CLIENT_IP,
        )
    )
    with pytest.raises(TargetUnavailable):
        await server._attached_target()
    assert calls == []
    await server.auth_completed()  # callback occurs only after key.verify
    assert await server._attached_target() == target
    assert [kind for kind, _ in calls] == ["admit"]
    server.connection_lost(None)
    await _drain_background_tasks()
    assert [kind for kind, _ in calls] == ["admit", "close"]
    assert calls[-1][1]["target"] == target


# --- clamp_direct_tcpip ---------------------------------------------------


def test_loopback_is_allowed():
    assert clamp_direct_tcpip("127.0.0.1") is True
    assert clamp_direct_tcpip("localhost") is True


@pytest.mark.parametrize(
    "dest",
    ["10.1.2.3", "0.0.0.0", "example.com", "169.254.169.254", "::1", ""],
)
def test_everything_else_is_refused(dest):
    """The workspace sshd enforces PermitOpen 127.0.0.1:* anyway, but refusing
    early gives a better error and keeps the gateway's own posture legible.
    ::1 is refused because the workspace listens on IPv4 loopback only."""
    assert clamp_direct_tcpip(dest) is False


# --- authentication -------------------------------------------------------


@pytest.mark.asyncio
async def test_upstream_is_not_dialled_during_auth():
    """Callback order is begin_auth -> validate_public_key. Resolving a target
    in begin_auth was measured at 100 upstream dials for 100 failed auths.

    Both callbacks are exercised, not just ``begin_auth``: that one is
    synchronous and so could not await a resolver even if someone put one
    there, which made the earlier single-callback version of this test close
    to a tautology. ``validate_public_key`` is the callback where a
    plausible edit really could reach the orchestrator -- see
    ``test_the_query_phase_performs_no_write_and_no_outbound_call``.
    """
    dials = []

    async def _resolver(handle, fingerprint):
        dials.append(handle)
        raise AssertionError("resolver must not run during authentication")

    key = asyncssh.generate_private_key("ssh-ed25519").convert_to_public()
    server = GatewaySSHServer(_context(resolve=_resolver), CLIENT_IP)

    assert server.begin_auth(HANDLE) is True
    assert server.validate_public_key(HANDLE, key) is True
    await asyncio.sleep(0)

    assert dials == []


@pytest.mark.asyncio
async def test_the_query_phase_performs_no_write_and_no_outbound_call():
    """``validate_public_key`` runs in asyncssh's publickey QUERY phase,
    before any signature exists (``auth.py:795``; ``connection.py:6211-6217``
    runs the callback ahead of ``key.verify``), so anything with a side
    effect here fires for anyone who merely OFFERS a key.

    That is not hypothetical: ``resolve_user_by_ssh_fingerprint`` used to
    fold a ``last_used_at`` bump into its own SELECT as a ``WITH bumped AS
    (UPDATE ...)`` CTE, and commit e17d209f ("make ssh fingerprint
    resolution a pure read") split it out for exactly this reason --
    ``last_used_at`` is the field a user checks to notice a stolen key, so a
    value an unauthenticated peer can stamp destroys the only detection
    signal on this surface. This test is what stops that being quietly
    reintroduced one layer up.

    Three assertions rather than one, because the defect has more than one
    shape. The callback is synchronous, so a plain ``await`` is not
    available; a real edit would either drive the write to completion some
    other way, or schedule it -- via ``self._schedule(...)`` (the module
    already has that helper, which is what makes the edit plausible) or a
    bare ``ensure_future``. The recorder catches anything that actually
    RUNS; the two task-set comparisons catch a scheduled write even before
    it runs; and the ``sleep(0)`` between them is what gives a scheduled
    coroutine the chance to start and be caught by the recorder as well.

    One shape is caught by NOTHING here, and that is correct rather than a
    hole: a bare ``bump(fingerprint)`` with neither ``await`` nor a
    schedule just builds a coroutine object that is never driven. Its body
    never executes, so it performs no write and is not the defect this test
    exists to catch -- it is a ``RuntimeWarning: coroutine ... was never
    awaited``, which pytest surfaces on its own. An earlier version of this
    docstring claimed the recorder caught it; it does not, because there is
    nothing to catch.

    ``test_auth_completed_bumps_last_used_at`` is the other half of the
    pair: this test proves the bump does not happen in the query phase,
    that one proves it does happen after ``key.verify``. Neither alone
    distinguishes "correctly placed" from "absent".
    """
    calls = []

    async def _recorder(*args, **kwargs):
        calls.append(args)
        return "att-1"

    async def _resolver(handle, fingerprint):
        calls.append(("resolve", handle))
        raise AssertionError("nothing may resolve during the query phase")

    context = _context(
        resolve=_resolver,
        mark_key_used=_recorder,
        record_attach=_recorder,
        close_attach=_recorder,
    )
    server = GatewaySSHServer(context, CLIENT_IP)
    key = asyncssh.generate_private_key("ssh-ed25519").convert_to_public()

    tasks_before = asyncio.all_tasks()
    background_before = set(mod._BACKGROUND_TASKS)

    assert server.validate_public_key(HANDLE, key) is True
    await asyncio.sleep(0)
    await asyncio.sleep(0)

    assert calls == []
    assert set(mod._BACKGROUND_TASKS) == background_before
    assert asyncio.all_tasks() - tasks_before == set()


def test_public_key_auth_records_the_fingerprint():
    key = asyncssh.generate_private_key("ssh-ed25519")
    server = GatewaySSHServer(_context(), CLIENT_IP)
    assert server.validate_public_key(HANDLE, key.convert_to_public()) is True
    assert server.presented_fingerprint == key.convert_to_public().get_fingerprint(
        "sha256"
    )
    assert server.public_key_auth_supported() is True


def test_password_auth_is_never_offered():
    server = GatewaySSHServer(_context(), CLIENT_IP)
    assert server.password_auth_supported() is False
    assert server.kbdint_auth_supported() is False


def test_remote_forwarding_is_refused():
    server = GatewaySSHServer(_context(), CLIENT_IP)
    assert server.server_requested("0.0.0.0", 8080) is False


def test_a_malformed_handle_is_refused_at_key_validation():
    """begin_auth deliberately accepts any username (it must not resolve
    anything); validate_public_key is where a handle that could never
    address a session stops."""
    key = asyncssh.generate_private_key("ssh-ed25519").convert_to_public()
    server = GatewaySSHServer(_context(), CLIENT_IP)
    assert server.validate_public_key("../../admin", key) is False
    assert server.presented_fingerprint is None


# --- CARRY 1: signature-algorithm narrowing -------------------------------


def test_validate_public_key_narrows_an_rsa_key_against_sha1():
    """CARRY 1, with its negative control immediately below.

    ``signature_algs`` is advisory server-side: ``SSHServerConnection.
    validate_public_key`` calls ``key.verify()`` (``connection.py:6217``) on
    the very object handed to this callback, and ``SSHKey.verify()`` checks
    only that key's own ``all_sig_algorithms`` (``public_key.py:587``).
    Removing the ``narrow_signature_algorithms(key)`` line from
    ``validate_public_key`` makes the first assertion below flip to True --
    i.e. this test fails -- because an unnarrowed RSA key verifies a SHA-1
    ``ssh-rsa`` signature exactly as readily as ``rsa-sha2-256``
    (test_unnarrowed_rsa_key_is_the_negative_control proves that directly).
    """
    key = asyncssh.generate_private_key("ssh-rsa", key_size=3072)
    pub = key.convert_to_public()
    data = b"session-id-and-auth-message"

    server = GatewaySSHServer(_context(), CLIENT_IP)
    assert server.validate_public_key(HANDLE, pub) is True

    assert pub.verify(data, key.sign(data, b"ssh-rsa")) is False
    assert pub.verify(data, key.sign(data, b"rsa-sha2-256")) is True


def test_unnarrowed_rsa_key_is_the_negative_control():
    """The same key, never passed through validate_public_key, accepts SHA-1.
    This is what makes the assertion above discriminating rather than a
    tautology about RSA keys in general."""
    key = asyncssh.generate_private_key("ssh-rsa", key_size=3072)
    pub = key.convert_to_public()
    data = b"session-id-and-auth-message"

    assert pub.verify(data, key.sign(data, b"ssh-rsa")) is True


def test_narrowing_leaves_an_ed25519_key_usable():
    """Narrowing must not be so aggressive it breaks the algorithm this
    gateway actually expects: an Ed25519 key has exactly one signature
    algorithm and SIGNATURE_ALGS keeps it."""
    key = asyncssh.generate_private_key("ssh-ed25519")
    pub = key.convert_to_public()
    data = b"session-id-and-auth-message"

    server = GatewaySSHServer(_context(), CLIENT_IP)
    assert server.validate_public_key(HANDLE, pub) is True
    assert pub.verify(data, key.sign(data, b"ssh-ed25519")) is True


def test_validate_public_key_fails_closed_if_narrowing_cannot_be_applied():
    """narrow_signature_algorithms raises AssertionError if a future asyncssh
    stops honouring the assignment. That must become a refusal, not an
    exception escaping into asyncssh's auth path and certainly not an
    accepted key that still speaks SHA-1."""

    class _Unnarrowable:
        sig_algorithms = (b"ssh-rsa", b"rsa-sha2-256")
        all_sig_algorithms = frozenset({b"ssh-rsa", b"rsa-sha2-256"})

        def get_fingerprint(self, hash_name):
            return "SHA256:abc"

        def __setattr__(self, name, value):
            pass

    server = GatewaySSHServer(_context(), CLIENT_IP)
    assert server.validate_public_key(HANDLE, _Unnarrowable()) is False
    assert server.presented_fingerprint is None


# --- CARRY 2: last_used_at bump ------------------------------------------


@pytest.mark.asyncio
async def test_auth_completed_bumps_last_used_at():
    """CARRY 2. Deleting the ``await bump(...)`` line leaves ``bumped``
    empty and this test fails. The bump is keyed by fingerprint because
    target resolution is lazy -- at this instant the gateway holds nothing
    else."""
    bumped = []

    async def _bump(fingerprint):
        bumped.append(fingerprint)

    server = _authenticated(GatewaySSHServer(_context(mark_key_used=_bump), CLIENT_IP))
    await server.auth_completed()

    assert bumped == ["SHA256:abc"]


@pytest.mark.asyncio
async def test_a_failing_bump_never_tears_down_an_authenticated_session():
    async def _bump(fingerprint):
        raise RuntimeError("orchestrator is down")

    server = _authenticated(GatewaySSHServer(_context(mark_key_used=_bump), CLIENT_IP))
    await server.auth_completed()  # must not raise


@pytest.mark.asyncio
async def test_the_bump_is_skipped_without_a_fingerprint():
    """auth_completed cannot fire before a key verified, but a context with
    no bump callable (or an unset fingerprint) must be inert rather than a
    TypeError inside asyncssh's userauth-success path."""
    bumped = []

    async def _bump(fingerprint):
        bumped.append(fingerprint)

    server = GatewaySSHServer(_context(mark_key_used=_bump), CLIENT_IP)
    await server.auth_completed()
    assert bumped == []


# --- CARRY 3: per-connection channel cap ----------------------------------


def test_session_open_is_capped_per_connection():
    """CARRY 3. ``max_channels_per_connection=3`` here; the fourth session
    open must be refused. Removing ``try_open_channel`` from
    ``session_requested`` makes the fourth call return a process instead of
    raising, and this test fails.

    Refused with OPEN_ADMINISTRATIVELY_PROHIBITED rather than ``return
    False`` so the client sees a reason instead of a bare 'Session
    refused'."""
    limiter = _limiter()
    server = GatewaySSHServer(_context(limiter=limiter), CLIENT_IP)

    processes = [server.session_requested() for _ in range(3)]
    assert all(p is not None for p in processes)

    with pytest.raises(asyncssh.ChannelOpenError) as excinfo:
        server.session_requested()
    assert excinfo.value.code == OPEN_ADMINISTRATIVELY_PROHIBITED


def test_closing_a_channel_returns_its_slot():
    """The cap is concurrent, not cumulative: a client that opens and closes
    sessions serially must never be throttled."""
    limiter = _limiter()
    server = GatewaySSHServer(_context(limiter=limiter), CLIENT_IP)

    for _ in range(10):
        process = server.session_requested()
        process.connection_lost(None)

    assert server.session_requested() is not None


def test_a_channel_slot_is_released_only_once():
    """asyncssh's channel cleanup calls connection_lost once, but a double
    call must not free a slot this connection does not hold -- that would
    let one connection mint extra capacity for itself."""
    limiter = _limiter()
    server = GatewaySSHServer(_context(limiter=limiter), CLIENT_IP)

    first = server.session_requested()
    server.session_requested()
    server.session_requested()
    first.connection_lost(None)
    first.connection_lost(None)

    server.session_requested()
    with pytest.raises(asyncssh.ChannelOpenError):
        server.session_requested()


def test_connection_lost_frees_every_channel_slot_still_held():
    """A channel opened and never closed (client vanished mid-session) must
    not leak a slot into the limiter's per-connection dict. The limiter
    deletes an entry the moment its count reaches zero, so an empty
    ``_channels`` is the observable proof."""
    limiter = _limiter()
    server = GatewaySSHServer(_context(limiter=limiter), CLIENT_IP)

    server.session_requested()
    server.session_requested()
    server.connection_lost(None)

    assert limiter._channels == {}


def test_session_requested_uses_asyncssh_min_sftp_version():
    """MIN_SFTP_VERSION lives in asyncssh.sftp, not asyncssh.constants."""
    server = GatewaySSHServer(_context(limiter=_limiter()), CLIENT_IP)
    process = server.session_requested()
    assert process._sftp_version == MIN_SFTP_VERSION
    assert MIN_SFTP_VERSION == 3


# --- direct-tcpip ---------------------------------------------------------


def test_connection_requested_refuses_before_reaching_the_forwarder():
    """A non-loopback destination must be refused by the clamp *before* the
    forwarder, so this returning False (rather than an awaitable that would
    go on to dial) is what proves the clamp actually guards it."""
    server = GatewaySSHServer(_context(), CLIENT_IP)
    assert server.connection_requested("169.254.169.254", 80, "orig", 1) is False


def test_connection_requested_reaches_the_forwarder_for_loopback():
    """The other half of the test above: without this, "returns False" would
    be indistinguishable from "the clamp refuses everything".

    An AWAITABLE, not a callable: asyncssh wraps a callable in
    ``SSHTCPStreamSession`` and calls it as ``handler(reader, writer)``
    instead of awaiting it, so the dial would never happen. See
    tests/test_ssh_gateway_upstream.py's
    ``test_forward_connection_is_awaited_not_called``."""
    server = GatewaySSHServer(_context(), CLIENT_IP)
    forwarder = server.connection_requested("127.0.0.1", 8080, "orig", 1)
    try:
        assert inspect.isawaitable(forwarder)
        assert not callable(forwarder)
    finally:
        forwarder.close()


# --- lazy resolution, attachment audit, attachment cap --------------------


@pytest.mark.asyncio
async def test_the_first_channel_resolves_and_records_an_attachment():
    resolved = []
    recorded = []

    async def _resolve(handle, fingerprint):
        resolved.append((handle, fingerprint))
        return _target()

    async def _record(fingerprint, handle, client_ip):
        recorded.append((fingerprint, handle, client_ip))
        return "att-1"

    limiter = _limiter()
    server = _authenticated(
        GatewaySSHServer(
            _context(limiter=limiter, resolve=_resolve, record_attach=_record),
            CLIENT_IP,
        )
    )

    target = await server._attached_target()

    assert target.thread_id == "t1"
    assert resolved == [(HANDLE, "SHA256:abc")]
    assert recorded == [("SHA256:abc", HANDLE, CLIENT_IP)]
    assert server.attachment_id == "att-1"


@pytest.mark.asyncio
async def test_a_second_channel_reuses_the_first_resolution():
    """One attachment row and one workspace-cap charge per CONNECTION, not
    per channel -- otherwise a JetBrains client (which opens several
    channels at once) would exhaust max_attachments_per_workspace by
    itself.

    THE ``await asyncio.sleep(0)`` IN EACH FAKE IS THE TEST. Without it
    neither fake ever yields to the loop, so the first ``gather`` leg runs
    start to finish before the second one begins, ``self._target`` is
    already set by then, and the outer fast-path check alone satisfies every
    assertion below -- ``_resolve_lock`` can be deleted outright with the
    whole suite still green (measured: it was). Any real resolver awaits an
    HTTP round trip and therefore yields, and with the yield restored the
    lock-less form resolves twice and charges the workspace cap twice
    (``{'t1': 2}``), which is the JetBrains case this exists for.

    The ``_attachments`` assertion is not redundant with the resolve count:
    the count alone would still pass if a future edit resolved once but
    charged ``try_attach`` on every channel.
    """
    resolved = []
    recorded = []

    async def _resolve(handle, fingerprint):
        await asyncio.sleep(0)
        resolved.append(handle)
        return _target()

    async def _record(fingerprint, handle, client_ip):
        await asyncio.sleep(0)
        recorded.append(handle)
        return "att-1"

    limiter = _limiter()
    server = _authenticated(
        GatewaySSHServer(
            _context(limiter=limiter, resolve=_resolve, record_attach=_record),
            CLIENT_IP,
        )
    )

    await asyncio.gather(server._attached_target(), server._attached_target())

    assert resolved == [HANDLE]
    assert recorded == [HANDLE]
    assert limiter._attachments == {"t1": 1}


@pytest.mark.asyncio
async def test_a_failing_attachment_write_does_not_refuse_the_session():
    """Audit is bookkeeping. A control-plane hiccup on the audit row must
    not cost the user a session that already authenticated and resolved."""

    async def _resolve(handle, fingerprint):
        return _target()

    async def _record(fingerprint, handle, client_ip):
        raise RuntimeError("orchestrator is down")

    server = _authenticated(
        GatewaySSHServer(
            _context(limiter=_limiter(), resolve=_resolve, record_attach=_record),
            CLIENT_IP,
        )
    )

    target = await server._attached_target()
    assert target.thread_id == "t1"
    assert server.attachment_id is None


@pytest.mark.asyncio
async def test_the_workspace_attachment_cap_refuses_with_a_readable_reason():
    """max_attachments_per_workspace=2 here. The third *connection* to the
    same workspace is refused, and the refusal reaches stderr with a
    retryable exit code rather than a bare channel failure."""

    async def _resolve(handle, fingerprint):
        return _target()

    limiter = _limiter()
    servers = [
        _authenticated(
            GatewaySSHServer(_context(limiter=limiter, resolve=_resolve), CLIENT_IP)
        )
        for _ in range(3)
    ]
    await servers[0]._attached_target()
    await servers[1]._attached_target()

    with pytest.raises(mod.AttachmentLimitReached):
        await servers[2]._attached_target()

    process = FakeProcess()
    await servers[2]._session_factory(process)
    assert "too many" in process.stderr_text
    assert process.exit_code == mod.ATTACHMENT_LIMIT_EXIT_CODE


@pytest.mark.asyncio
async def test_connection_lost_closes_the_attachment_and_detaches(monkeypatch):
    closed = []

    async def _resolve(handle, fingerprint):
        return _target()

    async def _record(fingerprint, handle, client_ip):
        return "att-1"

    async def _close(attachment_id, fingerprint, channels):
        closed.append((attachment_id, fingerprint, list(channels)))
        return 1

    limiter = _limiter()
    server = _authenticated(
        GatewaySSHServer(
            _context(
                limiter=limiter,
                resolve=_resolve,
                record_attach=_record,
                close_attach=_close,
            ),
            CLIENT_IP,
        )
    )
    await server._attached_target()

    # A workspace that cannot be dialled: the channel type must already be
    # recorded by the time the dial is tried, so the audit row still says
    # "they asked for sftp".
    async def _dial_fails(context, target):
        raise OSError("connection refused")

    monkeypatch.setattr(mod, "connect_upstream", _dial_fails)
    await server._session_factory(FakeProcess(subsystem="sftp"))

    server.connection_lost(None)
    await _drain_background_tasks()

    assert closed == [("att-1", "SHA256:abc", ["sftp"])]
    assert limiter._attachments == {}


@pytest.mark.asyncio
async def test_a_failing_attachment_close_is_swallowed():
    async def _resolve(handle, fingerprint):
        return _target()

    async def _record(fingerprint, handle, client_ip):
        return "att-1"

    async def _close(attachment_id, fingerprint, channels):
        raise RuntimeError("orchestrator is down")

    limiter = _limiter()
    server = _authenticated(
        GatewaySSHServer(
            _context(
                limiter=limiter,
                resolve=_resolve,
                record_attach=_record,
                close_attach=_close,
            ),
            CLIENT_IP,
        )
    )
    await server._attached_target()

    server.connection_lost(None)
    await _drain_background_tasks()

    # The workspace slot is freed regardless of whether the audit row closed.
    assert limiter._attachments == {}


def test_connection_lost_without_an_attachment_is_inert():
    """Most connections die during or just after auth, having resolved
    nothing. That path must not schedule a close for an attachment id that
    was never issued."""
    server = GatewaySSHServer(_context(limiter=_limiter()), CLIENT_IP)
    server.connection_lost(None)


# --- refusal messages on the session channel ------------------------------


@pytest.mark.asyncio
async def test_a_denied_target_is_refused_with_a_readable_reason():
    """The whole reason authorization happens at channel open rather than at
    auth: the user reads why, instead of 'Permission denied (publickey)'."""

    async def _resolve(handle, fingerprint):
        raise TargetDenied()

    server = _authenticated(
        GatewaySSHServer(_context(limiter=_limiter(), resolve=_resolve), CLIENT_IP)
    )
    process = FakeProcess()
    await server._session_factory(process)

    message, code = REFUSAL_MESSAGES["denied"]
    assert process.stderr_text == f"srw: {message}\n"
    assert process.exit_code == code


@pytest.mark.asyncio
@pytest.mark.parametrize("state", ["suspended", "reclaimed", "stale_binding", "failed"])
async def test_each_unavailable_state_keeps_its_own_message_and_exit_code(state):
    async def _resolve(handle, fingerprint):
        raise TargetUnavailable(state)

    server = _authenticated(
        GatewaySSHServer(_context(limiter=_limiter(), resolve=_resolve), CLIENT_IP)
    )
    process = FakeProcess()
    await server._session_factory(process)

    message, code = REFUSAL_MESSAGES[state]
    assert process.stderr_text == f"srw: {message}\n"
    assert process.exit_code == code


@pytest.mark.asyncio
async def test_an_unknown_state_falls_back_to_unreachable():
    """REFUSAL_MESSAGES is keyed by workspace state and the orchestrator can
    grow a new one; an unmapped state must not KeyError inside a channel
    callback."""

    async def _resolve(handle, fingerprint):
        raise TargetUnavailable("a-state-nobody-has-written-yet")

    server = _authenticated(
        GatewaySSHServer(_context(limiter=_limiter(), resolve=_resolve), CLIENT_IP)
    )
    process = FakeProcess()
    await server._session_factory(process)

    message, code = REFUSAL_MESSAGES["unreachable"]
    assert process.stderr_text == f"srw: {message}\n"
    assert process.exit_code == code


@pytest.mark.asyncio
async def test_the_channel_type_is_recorded_before_the_upstream_is_tried():
    """The audit row's ``channels`` must reflect what the client asked for
    even when the attach was refused -- 'they tried to open sftp and were
    turned away' is exactly what the table is for."""

    async def _resolve(handle, fingerprint):
        raise TargetDenied()

    server = _authenticated(
        GatewaySSHServer(_context(limiter=_limiter(), resolve=_resolve), CLIENT_IP)
    )
    await server._session_factory(FakeProcess(subsystem="sftp"))
    await server._session_factory(FakeProcess())
    await server._session_factory(FakeProcess(subsystem="sftp"))

    assert server.channel_types == ["sftp", "session"]


def test_a_client_supplied_subsystem_never_reaches_the_audit_row():
    """``channels`` is written straight into a ``text[]`` column whose
    endpoint caps it at 8 entries of 32 characters. The gateway records a
    MAPPED value from a two-word vocabulary, never the client's own string,
    so no client-controlled text reaches that column and the list can never
    grow past the cap however many channels are opened.

    ``ProxyProcess.subsystem_requested`` already refuses everything but
    sftp, so the long string below cannot arrive in production -- recording
    a mapped value rather than an echoed one is what makes that a defence in
    depth instead of the only defence."""
    server = _authenticated(GatewaySSHServer(_context(limiter=_limiter()), CLIENT_IP))

    server._note_channel_type(FakeProcess(subsystem="x" * 200))
    server._note_channel_type(FakeProcess(subsystem="sftp"))
    server._note_channel_type(FakeProcess())

    assert server.channel_types == [mod.SESSION_CHANNEL_TYPE, mod.SFTP_CHANNEL_TYPE]


# --- fix round 1: shutdown drain, late audit rows, half-wired contexts ----


@pytest.mark.asyncio
async def test_an_audit_row_written_after_the_close_is_closed_anyway():
    """The orphan window: connection_lost is synchronous and reads
    _attachment_id directly, so a connection lost while the record POST is
    in flight sees None and schedules no close. The row would then be
    written after the close and stay open forever.

    The fake record here blocks on an event, which is what puts
    connection_lost strictly inside the in-flight window rather than hoping
    the scheduler lands there. Moving the record inside _resolve_lock does
    NOT fix this -- connection_lost never takes that lock -- which is why
    the fix is a re-check after the await instead."""
    release = asyncio.Event()
    closed = []

    async def _resolve(handle, fingerprint):
        return _target()

    async def _record(fingerprint, handle, client_ip):
        await release.wait()
        return "att-late"

    async def _close(attachment_id, fingerprint, channels):
        closed.append(attachment_id)
        return 1

    limiter = _limiter()
    server = _authenticated(
        GatewaySSHServer(
            _context(
                limiter=limiter,
                resolve=_resolve,
                record_attach=_record,
                close_attach=_close,
            ),
            CLIENT_IP,
        )
    )

    attaching = asyncio.ensure_future(server._attached_target())
    await asyncio.sleep(0)
    await asyncio.sleep(0)

    # The peer vanishes while the audit POST is still in flight.
    server.connection_lost(None)
    assert closed == []
    assert limiter._attachments == {}

    release.set()
    await attaching
    await _drain_background_tasks()

    assert closed == ["att-late"]


@pytest.mark.asyncio
async def test_drain_background_tasks_awaits_in_flight_closes():
    """Task 8's shutdown calls this. Without it a rollout that stops the
    loop mid-close leaves those rows open, silently."""
    finished = []
    release = asyncio.Event()

    async def _resolve(handle, fingerprint):
        return _target()

    async def _record(fingerprint, handle, client_ip):
        return "att-1"

    async def _close(attachment_id, fingerprint, channels):
        await release.wait()
        finished.append(attachment_id)
        return 1

    server = _authenticated(
        GatewaySSHServer(
            _context(
                limiter=_limiter(),
                resolve=_resolve,
                record_attach=_record,
                close_attach=_close,
            ),
            CLIENT_IP,
        )
    )
    await server._attached_target()
    server.connection_lost(None)

    release.set()
    assert await mod.drain_background_tasks(timeout=5.0) == 0
    assert finished == ["att-1"]


@pytest.mark.asyncio
async def test_drain_reports_and_cancels_what_it_could_not_finish():
    """A shutdown that hangs on bookkeeping is worse than an unclosed audit
    row, so the drain has a ceiling -- and returns a number the caller can
    log rather than losing the row invisibly."""

    async def _resolve(handle, fingerprint):
        return _target()

    async def _record(fingerprint, handle, client_ip):
        return "att-1"

    async def _close(attachment_id, fingerprint, channels):
        await asyncio.Event().wait()  # never resolves

    server = _authenticated(
        GatewaySSHServer(
            _context(
                limiter=_limiter(),
                resolve=_resolve,
                record_attach=_record,
                close_attach=_close,
            ),
            CLIENT_IP,
        )
    )
    await server._attached_target()
    server.connection_lost(None)

    assert await mod.drain_background_tasks(timeout=0.01) == 1
    assert await mod.drain_background_tasks(timeout=0.01) == 0


@pytest.mark.asyncio
async def test_drain_is_a_no_op_with_nothing_in_flight():
    assert await mod.drain_background_tasks(timeout=0.01) == 0


def test_missing_required_names_only_the_fields_a_connection_needs():
    """The uniform Optional[Callable] typing hides that resolve/limiter/ca
    are required while the three audit callables genuinely are not. ``ca``
    joined the list with the upstream dial: ``connect_upstream`` mints this
    connection's certificate off it."""
    assert _context(ca=None).missing_required() == ("resolve", "limiter", "ca")
    assert _context(resolve=lambda *a: None).missing_required() == ("limiter",)
    assert (
        _context(resolve=lambda *a: None, limiter=_limiter()).missing_required() == ()
    )
    assert _context(
        resolve=lambda *a: None, limiter=_limiter(), ca=None
    ).missing_required() == ("ca",)


@pytest.mark.asyncio
async def test_a_half_wired_context_refuses_readably_instead_of_raising():
    """resolve=None used to reach `await None(...)` and throw a TypeError
    into asyncssh, which becomes an opaque internal error with nothing for
    the user or the operator to act on."""
    server = _authenticated(GatewaySSHServer(_context(limiter=_limiter()), CLIENT_IP))
    process = FakeProcess()
    await server._session_factory(process)

    assert process.stderr_text == f"srw: {mod.MISCONFIGURED_MESSAGE}\n"
    assert process.exit_code == mod.MISCONFIGURED_EXIT_CODE


def test_a_missing_limiter_refuses_the_channel_rather_than_uncapping_it():
    """Fail closed: a listener with no limiter must not accept unbounded
    channels just because there is no slot to charge."""
    server = _authenticated(
        GatewaySSHServer(_context(resolve=lambda *a: None), CLIENT_IP)
    )

    with pytest.raises(asyncssh.ChannelOpenError) as excinfo:
        server.session_requested()

    assert excinfo.value.code == OPEN_ADMINISTRATIVELY_PROHIBITED
    assert mod.MISCONFIGURED_MESSAGE in excinfo.value.reason


# --- fix round 2: the attach-slot leak -----------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("audit_outcome", ["unwired", "fails", "succeeds"])
async def test_a_peer_lost_during_resolve_never_leaks_an_attach_slot(audit_outcome):
    """``try_attach`` charges the workspace cap inside the resolve lock, but
    ``connection_lost`` can fire while ``resolve`` is still awaiting -- and
    it then finds ``_attached_workspace`` still ``None`` and detaches
    nothing. Only the re-check after the audit write can give that charge
    back.

    All three audit outcomes are parametrized because the leak was NOT
    uniform: ``_open_attachment_record`` returned early both when no
    ``record_attach`` was bound and when the write raised, and each early
    return skipped the release. Only the "succeeds" leg reached it. That
    made this look like a rare corner, and it is not -- ``_attachments``
    only ever climbs, ``max_attachments_per_workspace`` defaults to 4, and
    four leaks make the workspace refuse SSH until the gateway pod
    restarts. The two triggers also correlate: a degraded orchestrator
    makes both the lost peer and the failed audit write likelier at once.

    The ``asyncio.Event`` is what puts ``connection_lost`` strictly inside
    the resolve window rather than hoping the scheduler lands there.
    """
    release = asyncio.Event()
    closed = []

    async def _resolve(handle, fingerprint):
        await release.wait()
        return _target()

    async def _record_fails(fingerprint, handle, client_ip):
        raise RuntimeError("orchestrator is down")

    async def _record_ok(fingerprint, handle, client_ip):
        return "att-1"

    async def _close(attachment_id, fingerprint, channels):
        closed.append(attachment_id)
        return 1

    record = {
        "unwired": None,
        "fails": _record_fails,
        "succeeds": _record_ok,
    }[audit_outcome]

    limiter = _limiter()
    server = _authenticated(
        GatewaySSHServer(
            _context(
                limiter=limiter,
                resolve=_resolve,
                record_attach=record,
                close_attach=_close,
            ),
            CLIENT_IP,
        )
    )

    attaching = asyncio.ensure_future(server._attached_target())
    await asyncio.sleep(0)
    await asyncio.sleep(0)

    # The peer vanishes while resolve is still in flight: nothing is charged
    # yet, so connection_lost has nothing to give back.
    server.connection_lost(None)
    assert limiter._attachments == {}

    release.set()
    await attaching
    await _drain_background_tasks()

    assert limiter._attachments == {}
    # Only the leg that actually opened a row has one to close.
    assert closed == (["att-1"] if audit_outcome == "succeeds" else [])


@pytest.mark.asyncio
async def test_a_live_connection_keeps_its_attach_slot_after_a_failed_audit_write():
    """The negative half of the test above: the release is conditional on
    the peer being GONE. A failed audit write on a live connection must not
    hand the workspace slot back while the session is still using it --
    otherwise the cap would be trivially bypassable by a client that can
    make the audit write fail."""

    async def _resolve(handle, fingerprint):
        return _target()

    async def _record(fingerprint, handle, client_ip):
        raise RuntimeError("orchestrator is down")

    limiter = _limiter()
    server = _authenticated(
        GatewaySSHServer(
            _context(limiter=limiter, resolve=_resolve, record_attach=_record),
            CLIENT_IP,
        )
    )

    await server._attached_target()
    assert limiter._attachments == {"t1": 1}

    server.connection_lost(None)
    assert limiter._attachments == {}


# --- a Session's workspace: the access lease, the wake, the four cases ----

LEASE = "6f9619ff-8b86-4011-b42d-00cf4fc964ff"
BINDING = "b" * 64


class ContainerAccess:
    """The three signed calls on a Session's workspace, recorded in order."""

    def __init__(self, *answers, renewals=()):
        self.calls: list[tuple[str, dict]] = []
        self.answers = list(answers)
        self.renewals = list(renewals)

    async def admit(self, **kwargs):
        self.calls.append(("admit", kwargs))
        answer = self.answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer

    async def renew(self, **kwargs):
        self.calls.append(("renew", kwargs))
        answer = self.renewals.pop(0) if self.renewals else True
        if isinstance(answer, Exception):
            raise answer
        return answer

    async def close(self, **kwargs):
        self.calls.append(("close", kwargs))
        return True

    def kinds(self):
        return [kind for kind, _ in self.calls]

    def context(self, **overrides):
        base = dict(
            limiter=_limiter(),
            container_admit=self.admit,
            container_renew=self.renew,
            container_close=self.close,
        )
        base.update(overrides)
        return _context(**base)


def _ready():
    return {"state": "ready", "lease_id": LEASE, "binding": BINDING}


async def _signed_in(context) -> GatewaySSHServer:
    server = _authenticated(GatewaySSHServer(context, CLIENT_IP))
    await server.auth_completed()
    return server


def _resolving(*outcomes):
    """A resolver that answers each outcome in turn (an exception is raised)."""
    remaining = list(outcomes)
    calls = []

    async def resolve(handle, fingerprint):
        calls.append((handle, fingerprint))
        outcome = remaining.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    resolve.calls = calls
    return resolve


@pytest.mark.asyncio
async def test_a_container_target_is_admitted_renewed_and_closed(monkeypatch):
    monkeypatch.setattr(mod, "VM_RENEW_INTERVAL_SECONDS", 0.01)
    access = ContainerAccess(_ready())
    server = await _signed_in(access.context(resolve=_resolving(_target())))

    target = await server._attached_target()

    assert (target.lease_id, target.binding) == (LEASE, BINDING)
    assert target.pod_ip == _target().pod_ip
    [(_, admit)] = access.calls
    assert admit == {
        "connection_id": server._connection_id,
        "handle": HANDLE,
        "fingerprint": "SHA256:abc",
    }
    for _ in range(100):
        if access.kinds().count("renew") >= 2:
            break
        await asyncio.sleep(0.01)
    assert access.kinds()[:3] == ["admit", "renew", "renew"]
    renewal = access.calls[1][1]
    assert (renewal["target"].lease_id, renewal["target"].binding) == (LEASE, BINDING)

    server.connection_lost(None)
    await _drain_background_tasks()
    await asyncio.sleep(0.03)
    assert access.kinds().count("close") == 1
    closing = next(kwargs for kind, kwargs in access.calls if kind == "close")
    assert (closing["target"].lease_id, closing["target"].binding) == (LEASE, BINDING)
    renewals = access.kinds().count("renew")
    await asyncio.sleep(0.03)
    assert access.kinds().count("renew") == renewals


@pytest.mark.asyncio
async def test_a_connection_is_admitted_only_after_authentication():
    access = ContainerAccess(_ready())
    server = _authenticated(
        GatewaySSHServer(access.context(resolve=_resolving(_target())), CLIENT_IP)
    )

    target = await server._attached_target()

    assert target.lease_id is None
    assert access.calls == []


@pytest.mark.asyncio
async def test_a_suspended_session_is_woken_and_told_waking():
    access = ContainerAccess({"state": "waking"})
    server = await _signed_in(
        access.context(resolve=_resolving(TargetUnavailable("suspended")))
    )
    process = FakeProcess()

    await server._session_factory(process)

    message, code = REFUSAL_MESSAGES["waking"]
    assert (message, code) == ("workspace is waking - reconnect in a moment", 75)
    assert process.stderr_text == f"srw: {message}\n"
    assert process.exit_code == code
    assert access.kinds() == ["admit"]


@pytest.mark.asyncio
async def test_a_failed_container_admit_still_serves_the_target(caplog):
    access = ContainerAccess(TargetUnavailable("unreachable"))
    server = await _signed_in(access.context(resolve=_resolving(_target())))

    with caplog.at_level("WARNING", logger=mod.__name__):
        target = await server._attached_target()

    assert target == _target()
    assert target.lease_id is None
    warnings = [r for r in caplog.records if r.levelname == "WARNING"]
    assert len(warnings) == 1
    server.connection_lost(None)
    await _drain_background_tasks()
    assert access.kinds() == ["admit"]


@pytest.mark.asyncio
async def test_a_failed_admit_after_a_refusal_keeps_the_refusal():
    access = ContainerAccess(TargetUnavailable("unreachable"))
    server = await _signed_in(
        access.context(resolve=_resolving(TargetUnavailable("suspended")))
    )

    with pytest.raises(TargetUnavailable) as refused:
        await server._attached_target()

    assert refused.value.state == "suspended"


@pytest.mark.asyncio
async def test_an_idle_release_before_its_mark_is_cancelled_and_the_connection_served():
    """Case 1: the target read answers ``ending`` for the pending idle
    release; the admit cancels it and takes a lease; the gateway reads the
    target again (now live) and serves it with that lease."""
    resolve = _resolving(TargetUnavailable("ending"), _target())
    access = ContainerAccess(_ready())
    server = await _signed_in(access.context(resolve=resolve))

    target = await server._attached_target()

    assert len(resolve.calls) == 2
    assert (target.thread_id, target.lease_id, target.binding) == ("t1", LEASE, BINDING)
    assert access.kinds() == ["admit"]
    server.connection_lost(None)
    await _drain_background_tasks()
    assert access.kinds() == ["admit", "close"]


@pytest.mark.asyncio
async def test_a_cancelled_release_whose_target_cannot_be_read_again_gives_its_lease_back():
    resolve = _resolving(
        TargetUnavailable("ending"), TargetUnavailable("stale_binding")
    )
    access = ContainerAccess(_ready())
    server = await _signed_in(access.context(resolve=resolve))

    with pytest.raises(TargetUnavailable) as refused:
        await server._attached_target()
    await _drain_background_tasks()

    assert refused.value.state == "stale_binding"
    assert access.kinds() == ["admit", "close"]
    assert access.calls[1][1]["target"].lease_id == LEASE


@pytest.mark.asyncio
@pytest.mark.parametrize("first", ["ending", "suspended"])
async def test_an_idle_release_past_its_mark_is_told_waking(first):
    """Cases 2 and 3: past the mark, or cut off between its settle and its
    finish, the pending marker makes the target read answer ``ending``; the
    admit answers ``waking``."""
    access = ContainerAccess({"state": "waking"})
    server = await _signed_in(
        access.context(resolve=_resolving(TargetUnavailable(first)))
    )

    with pytest.raises(TargetUnavailable) as refused:
        await server._attached_target()

    assert refused.value.state == "waking"
    assert access.kinds() == ["admit"]


@pytest.mark.asyncio
async def test_an_end_is_not_told_waking():
    """Case 4: End sets the Session ``ended`` first, so the target read
    answers ``ended`` and no admit is made; a pending End on a Session that
    is not ended stays ``ending``."""
    access = ContainerAccess({"state": "ending"})
    ended = await _signed_in(
        access.context(resolve=_resolving(TargetUnavailable("ended")))
    )
    with pytest.raises(TargetUnavailable) as refused:
        await ended._attached_target()
    assert refused.value.state == "ended"
    assert access.calls == []

    ending = await _signed_in(
        access.context(resolve=_resolving(TargetUnavailable("ending")))
    )
    with pytest.raises(TargetUnavailable) as refused:
        await ending._attached_target()
    assert refused.value.state == "ending"
    assert access.kinds() == ["admit"]


@pytest.mark.asyncio
async def test_a_restoring_target_asks_the_container_admit():
    """A restore that failed once leaves the target read answering
    ``restoring`` with nothing running: the admit is asked (it has the
    restore asked for again) and the person is told what the read said."""
    resolve = _resolving(TargetUnavailable("restoring"))
    access = ContainerAccess({"state": "restoring"})
    server = await _signed_in(access.context(resolve=resolve))
    process = FakeProcess()

    await server._session_factory(process)

    message, code = REFUSAL_MESSAGES["restoring"]
    assert (message, code) == (
        "workspace is still starting - reconnect in a moment",
        75,
    )
    assert process.stderr_text == f"srw: {message}\n"
    assert process.exit_code == code
    assert access.kinds() == ["admit"]
    assert len(resolve.calls) == 1
    assert server._target is None


@pytest.mark.asyncio
async def test_a_restore_that_finished_between_the_reads_is_served():
    resolve = _resolving(TargetUnavailable("restoring"), _target())
    access = ContainerAccess(_ready())
    server = await _signed_in(access.context(resolve=resolve))

    target = await server._attached_target()

    assert len(resolve.calls) == 2
    assert (target.thread_id, target.lease_id, target.binding) == ("t1", LEASE, BINDING)
    assert access.kinds() == ["admit"]
    server.connection_lost(None)
    await _drain_background_tasks()
    assert access.kinds() == ["admit", "close"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure",
    [TargetUnavailable("unreachable"), TargetDenied()],
    ids=["unreachable", "denied-404"],
)
async def test_a_failing_admit_after_restoring_refuses_as_the_target_read_said(failure):
    access = ContainerAccess(failure)
    server = await _signed_in(
        access.context(resolve=_resolving(TargetUnavailable("restoring")))
    )

    with pytest.raises(TargetUnavailable) as refused:
        await server._attached_target()

    assert refused.value.state == "restoring"
    assert access.kinds() == ["admit"]


@pytest.mark.asyncio
async def test_an_unauthenticated_connection_does_not_ask_after_restoring():
    access = ContainerAccess({"state": "restoring"})
    server = _authenticated(
        GatewaySSHServer(
            access.context(resolve=_resolving(TargetUnavailable("restoring"))),
            CLIENT_IP,
        )
    )

    with pytest.raises(TargetUnavailable) as refused:
        await server._attached_target()

    assert refused.value.state == "restoring"
    assert access.calls == []


@pytest.mark.asyncio
async def test_a_live_target_the_admit_refuses_is_refused():
    """A release passed its mark between the target read and the admit."""
    access = ContainerAccess({"state": "waking"})
    server = await _signed_in(access.context(resolve=_resolving(_target())))
    process = FakeProcess()

    await server._session_factory(process)

    assert process.exit_code == 75
    assert "waking" in process.stderr_text
    assert server._target is None


async def _until_calls(access, predicate):
    async with asyncio.timeout(5):
        while not predicate(access.kinds()):
            await asyncio.sleep(0.01)


@pytest.mark.asyncio
@pytest.mark.parametrize("refusal", ["ended", "ending", "waking", "stale_binding"])
async def test_a_renew_refused_and_then_a_refusal_closes_the_connection(
    monkeypatch, refusal
):
    """Ruling V62: a refused renew alone does not cut the connection; the
    admit asked again does, when it answers a refusal state."""
    monkeypatch.setattr(mod, "VM_RENEW_INTERVAL_SECONDS", 0.01)
    access = ContainerAccess(_ready(), {"state": refusal}, renewals=[False])
    server = await _signed_in(access.context(resolve=_resolving(_target())))
    upstream = FakeUpstream()
    await server._attached_target()
    server._upstream_conn = upstream

    await _until_calls(access, lambda kinds: kinds.count("admit") == 2)
    await _drain_background_tasks()
    await asyncio.sleep(0.05)

    # The lease that ran out is not live: nothing is given back for it.
    assert access.kinds() == ["admit", "renew", "admit"]
    assert upstream.closed is True
    assert server._upstream_conn is None
    with pytest.raises(TargetUnavailable) as refused:
        await server._upstream()
    assert refused.value.state == "stale_binding"
    server.connection_lost(None)
    await _drain_background_tasks()
    assert "close" not in access.kinds()


@pytest.mark.asyncio
async def test_a_renew_refused_and_then_live_keeps_the_connection_and_stops_asking(
    monkeypatch,
):
    monkeypatch.setattr(mod, "VM_RENEW_INTERVAL_SECONDS", 0.01)
    access = ContainerAccess(_ready(), {"state": "live"}, renewals=[False])
    server = await _signed_in(access.context(resolve=_resolving(_target())))
    upstream = FakeUpstream()
    await server._attached_target()
    server._upstream_conn = upstream

    await _until_calls(access, lambda kinds: kinds.count("admit") == 2)
    await asyncio.sleep(0.05)

    assert access.kinds() == ["admit", "renew", "admit"]
    assert upstream.closed is False
    assert server._container_lease is None
    assert server._container_lease_missing is False
    assert server._container_access_closed is False
    server.connection_lost(None)
    await _drain_background_tasks()
    assert "close" not in access.kinds()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure",
    [TargetUnavailable("unreachable"), TargetDenied(), {"state": "unreachable"}],
    ids=["transport_or_5xx", "404", "unreadable_answer"],
)
async def test_a_renew_refused_keeps_asking_while_the_admit_fails(monkeypatch, failure):
    monkeypatch.setattr(mod, "VM_RENEW_INTERVAL_SECONDS", 0.01)
    access = ContainerAccess(_ready(), failure, failure, _ready(), renewals=[False])
    server = await _signed_in(access.context(resolve=_resolving(_target())))
    upstream = FakeUpstream()
    await server._attached_target()
    server._upstream_conn = upstream

    await _until_calls(access, lambda kinds: kinds.count("renew") >= 2)

    assert access.kinds()[:6] == ["admit", "renew", "admit", "admit", "admit", "renew"]
    assert upstream.closed is False
    assert server._container_lease == mod._ContainerLease(LEASE, BINDING)
    server.connection_lost(None)
    await _drain_background_tasks()


@pytest.mark.asyncio
async def test_live_on_a_later_channel_clears_an_earlier_failed_admit(monkeypatch):
    """The first channel's admit failed and its attach was refused by the
    cap; the next channel's admit answers ``live``: nothing is asked again."""
    monkeypatch.setattr(mod, "VM_RENEW_INTERVAL_SECONDS", 0.01)
    limiter = _limiter(max_attachments_per_workspace=1)
    assert limiter.try_attach("t1")
    access = ContainerAccess(TargetUnavailable("unreachable"), {"state": "live"})
    server = await _signed_in(
        access.context(limiter=limiter, resolve=_resolving(_target(), _target()))
    )

    with pytest.raises(mod.AttachmentLimitReached):
        await server._attached_target()
    assert server._container_lease_missing is True
    limiter.detach("t1")
    await server._attached_target()
    await asyncio.sleep(0.05)

    assert access.kinds() == ["admit", "admit"]
    assert server._container_lease_missing is False
    assert server._container_renew_task is None
    server.connection_lost(None)
    await _drain_background_tasks()


@pytest.mark.asyncio
async def test_a_renew_that_cannot_reach_the_orchestrator_keeps_the_connection(
    monkeypatch,
):
    monkeypatch.setattr(mod, "VM_RENEW_INTERVAL_SECONDS", 0.01)
    access = ContainerAccess(
        _ready(), renewals=[TargetUnavailable("unreachable"), True]
    )
    server = await _signed_in(access.context(resolve=_resolving(_target())))
    upstream = FakeUpstream()
    await server._attached_target()
    server._upstream_conn = upstream

    for _ in range(100):
        if access.kinds().count("renew") >= 3:
            break
        await asyncio.sleep(0.01)

    assert access.kinds()[:4] == ["admit", "renew", "renew", "renew"]
    assert "close" not in access.kinds()
    assert upstream.closed is False
    assert server._upstream_conn is upstream
    server.connection_lost(None)
    await _drain_background_tasks()
    assert access.kinds().count("close") == 1


@pytest.mark.asyncio
async def test_the_attachment_cap_gives_the_lease_back():
    limiter = _limiter(max_attachments_per_workspace=1)
    assert limiter.try_attach("t1")
    access = ContainerAccess(_ready())
    server = await _signed_in(
        access.context(limiter=limiter, resolve=_resolving(_target()))
    )

    with pytest.raises(mod.AttachmentLimitReached):
        await server._attached_target()
    await _drain_background_tasks()

    assert access.kinds() == ["admit", "close"]


class FakeUpstream:
    def __init__(self):
        self.closed = False

    def close(self):
        self.closed = True

    async def wait_closed(self):
        return None


# --- fix round 1: the lease is never left behind or lost -------------------


@pytest.mark.asyncio
async def test_a_peer_that_disconnects_during_the_admit_leaves_no_live_lease():
    """The peer goes while the admit is in flight; the admit then answers
    ``ready``. The lease it took must be given back, not left live."""
    admitting, answer = asyncio.Event(), asyncio.Event()
    access = ContainerAccess()

    async def slow_admit(**kwargs):
        access.calls.append(("admit", kwargs))
        admitting.set()
        await answer.wait()
        return _ready()

    server = await _signed_in(
        access.context(resolve=_resolving(_target()), container_admit=slow_admit)
    )
    attaching = asyncio.create_task(server._attached_target())
    await asyncio.wait_for(admitting.wait(), timeout=5)

    server.connection_lost(None)
    answer.set()
    await attaching
    await _drain_background_tasks()

    assert access.kinds() == ["admit", "close"]
    closing = access.calls[1][1]["target"]
    assert (closing.lease_id, closing.binding) == (LEASE, BINDING)
    assert server._container_renew_task is None


@pytest.mark.asyncio
async def test_a_readmit_waits_for_the_previous_lease_to_be_given_back():
    """The same connection re-opens the same lease row (one holder per
    connection). A give-back still running must not close the lease the
    next channel's admit just took."""
    limiter = _limiter(max_attachments_per_workspace=1)
    assert limiter.try_attach("t1")
    closing, closed = asyncio.Event(), asyncio.Event()
    access = ContainerAccess(_ready(), _ready())

    async def slow_close(**kwargs):
        access.calls.append(("close", kwargs))
        closing.set()
        await closed.wait()
        access.calls.append(("closed", {}))
        return True

    server = await _signed_in(
        access.context(
            limiter=limiter,
            resolve=_resolving(_target(), _target()),
            container_close=slow_close,
        )
    )
    with pytest.raises(mod.AttachmentLimitReached):
        await server._attached_target()
    await asyncio.wait_for(closing.wait(), timeout=5)
    limiter.detach("t1")

    second = asyncio.create_task(server._attached_target())
    for _ in range(5):
        await asyncio.sleep(0)
    assert access.kinds() == ["admit", "close"]

    closed.set()
    target = await asyncio.wait_for(second, timeout=5)

    assert access.kinds() == ["admit", "close", "closed", "admit"]
    assert target.lease_id == LEASE
    server.connection_lost(None)
    await _drain_background_tasks()


@pytest.mark.asyncio
async def test_a_cached_target_starts_the_renewal(monkeypatch):
    """The first pass was cancelled after the target was kept (during the
    audit write): a later channel's cached target starts the renewal."""
    monkeypatch.setattr(mod, "VM_RENEW_INTERVAL_SECONDS", 0.01)
    recording = asyncio.Event()

    async def record_forever(fingerprint, handle, client_ip):
        recording.set()
        await asyncio.Event().wait()

    access = ContainerAccess(_ready())
    server = await _signed_in(
        access.context(resolve=_resolving(_target()), record_attach=record_forever)
    )
    first = asyncio.create_task(server._attached_target())
    await asyncio.wait_for(recording.wait(), timeout=5)
    first.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first
    assert server._target is not None
    assert server._container_renew_task is None

    assert (await server._attached_target()).lease_id == LEASE

    for _ in range(100):
        if "renew" in access.kinds():
            break
        await asyncio.sleep(0.01)
    assert "renew" in access.kinds()
    server.connection_lost(None)
    await _drain_background_tasks()


@pytest.mark.asyncio
async def test_a_connection_without_a_lease_asks_again_and_adopts_it(
    monkeypatch, caplog
):
    monkeypatch.setattr(mod, "VM_RENEW_INTERVAL_SECONDS", 0.01)
    access = ContainerAccess(
        TargetUnavailable("unreachable"),
        TargetUnavailable("unreachable"),
        TargetUnavailable("unreachable"),
        _ready(),
    )
    server = await _signed_in(access.context(resolve=_resolving(_target())))
    upstream = FakeUpstream()

    with caplog.at_level("DEBUG", logger=mod.__name__):
        target = await server._attached_target()
        server._upstream_conn = upstream
        assert target.lease_id is None
        for _ in range(200):
            if "renew" in access.kinds():
                break
            await asyncio.sleep(0.01)

    # Three failed asks (one WARNING, for the first), then the lease, renewed.
    assert access.kinds()[:5] == ["admit", "admit", "admit", "admit", "renew"]
    renewal = next(kwargs for kind, kwargs in access.calls if kind == "renew")
    assert (renewal["target"].lease_id, renewal["target"].binding) == (LEASE, BINDING)
    assert len([r for r in caplog.records if r.levelname == "WARNING"]) == 1
    assert upstream.closed is False

    server.connection_lost(None)
    await _drain_background_tasks()
    assert access.kinds().count("close") == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "answer",
    [{"state": "waking"}, {"state": "ended"}],
    ids=["waking", "ended"],
)
async def test_a_connection_without_a_lease_is_closed_when_the_workspace_no_longer_serves(
    monkeypatch, answer
):
    monkeypatch.setattr(mod, "VM_RENEW_INTERVAL_SECONDS", 0.01)
    access = ContainerAccess(TargetUnavailable("unreachable"), answer)
    server = await _signed_in(access.context(resolve=_resolving(_target())))
    upstream = FakeUpstream()
    await server._attached_target()
    server._upstream_conn = upstream

    for _ in range(100):
        if upstream.closed:
            break
        await asyncio.sleep(0.01)

    assert access.kinds() == ["admit", "admit"]
    assert upstream.closed is True
    assert server._upstream_conn is None
    with pytest.raises(TargetUnavailable) as refused:
        await server._upstream()
    assert refused.value.state == "stale_binding"
    await asyncio.sleep(0.03)
    assert access.kinds() == ["admit", "admit"]
    server.connection_lost(None)
    await _drain_background_tasks()
    assert "close" not in access.kinds()


# --- fix round 2: a Session that is never released, a denied retry, a lease
# --- granted while the peer leaves -----------------------------------------


async def _intervals(count: int = 5) -> None:
    await asyncio.sleep(0.01 * count)


@pytest.mark.asyncio
async def test_a_session_with_a_volume_is_served_without_a_lease(monkeypatch, caplog):
    """The admit answers ``live`` (a Session the release never takes): the
    target is served as before the stage, with no lease, no renewal and no
    second ask."""
    monkeypatch.setattr(mod, "VM_RENEW_INTERVAL_SECONDS", 0.01)
    access = ContainerAccess({"state": "live"})
    server = await _signed_in(access.context(resolve=_resolving(_target())))
    upstream = FakeUpstream()

    with caplog.at_level("DEBUG", logger=mod.__name__):
        target = await server._attached_target()
        server._upstream_conn = upstream
        await _intervals()
        assert await server._attached_target() is target

    assert target == _target()
    assert target.lease_id is None
    assert access.kinds() == ["admit"]
    assert server._container_renew_task is None
    assert upstream.closed is False
    assert [r for r in caplog.records if r.levelname == "WARNING"] == []
    server.connection_lost(None)
    await _drain_background_tasks()
    assert access.kinds() == ["admit"]


@pytest.mark.asyncio
async def test_live_after_a_refusal_is_the_refusal_the_gateway_had():
    """After ``suspended`` the admit cannot sensibly answer ``live`` (the
    workspace changed between the two reads): the person is told the
    refusal the target read gave, as before the stage."""
    access = ContainerAccess({"state": "live"})
    server = await _signed_in(
        access.context(resolve=_resolving(TargetUnavailable("suspended")))
    )

    with pytest.raises(TargetUnavailable) as refused:
        await server._attached_target()

    assert refused.value.state == "suspended"
    assert access.kinds() == ["admit"]
    assert server._container_lease is None


@pytest.mark.asyncio
async def test_a_retried_admit_that_answers_live_stops_asking(monkeypatch):
    monkeypatch.setattr(mod, "VM_RENEW_INTERVAL_SECONDS", 0.01)
    access = ContainerAccess(TargetUnavailable("unreachable"), {"state": "live"})
    server = await _signed_in(access.context(resolve=_resolving(_target())))
    upstream = FakeUpstream()
    await server._attached_target()
    server._upstream_conn = upstream

    for _ in range(100):
        if len(access.kinds()) >= 2:
            break
        await asyncio.sleep(0.01)
    await _intervals()

    assert access.kinds() == ["admit", "admit"]
    assert upstream.closed is False
    assert server._container_access_closed is False
    assert await server._upstream() is upstream
    server.connection_lost(None)
    await _drain_background_tasks()
    assert access.kinds() == ["admit", "admit"]


@pytest.mark.asyncio
async def test_a_retried_admit_that_is_denied_keeps_the_connection_and_asks_again(
    monkeypatch,
):
    """A 404 (also an orchestrator older than the gateway, without the
    route) is a failed ask, as for the first admit: never a cut."""
    monkeypatch.setattr(mod, "VM_RENEW_INTERVAL_SECONDS", 0.01)
    access = ContainerAccess(
        TargetUnavailable("unreachable"), TargetDenied(), TargetDenied(), _ready()
    )
    server = await _signed_in(access.context(resolve=_resolving(_target())))
    upstream = FakeUpstream()
    await server._attached_target()
    server._upstream_conn = upstream

    for _ in range(200):
        if "renew" in access.kinds():
            break
        await asyncio.sleep(0.01)

    assert access.kinds()[:5] == ["admit", "admit", "admit", "admit", "renew"]
    assert upstream.closed is False
    assert server._container_access_closed is False
    server.connection_lost(None)
    await _drain_background_tasks()
    assert access.kinds().count("close") == 1


@pytest.mark.asyncio
async def test_a_peer_that_leaves_during_a_retried_admit_leaves_no_live_lease(
    monkeypatch,
):
    """The orchestrator grants the lease while the peer is leaving: the
    renew task is cancelled mid-admit, and the lease is still given back."""
    monkeypatch.setattr(mod, "VM_RENEW_INTERVAL_SECONDS", 0.01)
    asking, answer = asyncio.Event(), asyncio.Event()
    access = ContainerAccess(TargetUnavailable("unreachable"))

    async def admit(**kwargs):
        access.calls.append(("admit", kwargs))
        if len(access.calls) == 1:
            raise TargetUnavailable("unreachable")
        asking.set()
        await answer.wait()
        return _ready()

    server = await _signed_in(
        access.context(resolve=_resolving(_target()), container_admit=admit)
    )
    await server._attached_target()
    await asyncio.wait_for(asking.wait(), timeout=5)

    server.connection_lost(None)
    await asyncio.sleep(0)
    assert (
        server._container_renew_task.cancelled() or server._container_renew_task.done()
    )
    answer.set()
    for _ in range(3):
        await _drain_background_tasks()
        await asyncio.sleep(0)

    assert access.kinds() == ["admit", "admit", "close"]
    closing = access.calls[2][1]["target"]
    assert (closing.lease_id, closing.binding) == (LEASE, BINDING)


@pytest.mark.asyncio
async def test_a_first_admit_cancelled_after_the_grant_gives_the_lease_back():
    """The channel's task is cancelled while its first admit is in flight
    (the peer is leaving); the lease the orchestrator grants then is given
    back, and a later admit on the connection waits for that."""
    asking, answer = asyncio.Event(), asyncio.Event()
    access = ContainerAccess(_ready())

    async def admit(**kwargs):
        access.calls.append(("admit", kwargs))
        if len(access.calls) == 1:
            asking.set()
            await answer.wait()
        return _ready()

    server = await _signed_in(
        access.context(resolve=_resolving(_target(), _target()), container_admit=admit)
    )
    first = asyncio.create_task(server._attached_target())
    await asyncio.wait_for(asking.wait(), timeout=5)
    first.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first

    second = asyncio.create_task(server._attached_target())
    for _ in range(5):
        await asyncio.sleep(0)
    assert access.kinds() == ["admit"]

    answer.set()
    target = await asyncio.wait_for(second, timeout=5)

    assert access.kinds() == ["admit", "close", "admit"]
    closing = access.calls[1][1]["target"]
    assert (closing.lease_id, closing.binding) == (LEASE, BINDING)
    assert target.lease_id == LEASE
    server.connection_lost(None)
    await _drain_background_tasks()
