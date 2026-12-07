"""The access lease an open IDE WebSocket holds on its owner's workspace.

While a person has a job's or a Session's browser IDE open on its Kubernetes
workspace Pod, its WebSocket proxy holds one lease in
``workspace_access_leases`` (``orchestrator.services.workspace_access_leases``),
which the idle release respects. The proxy opens it once the browser's socket
is accepted, renews it on each pass of its lifecycle supervisor and closes it
when the socket ends. A socket that drops without that close stops renewing,
and the lease runs out by itself (``ACCESS_LEASE_TTL_SECONDS``).

A lease that cannot be written never breaks the IDE: every method logs its own
failure (one WARNING per lease, DEBUG after that) and returns.
"""

from __future__ import annotations

import logging
import time
from typing import Any, Literal
from uuid import UUID, uuid4

from orchestrator.services.workspace_access_leases import (
    acquire_access_lease,
    close_access_lease,
    prune_access_leases,
    renew_access_lease,
)

logger = logging.getLogger(__name__)

PRUNE_INTERVAL_SECONDS = 3600.0

# time.monotonic() of this process's last prune; None until the first.
_last_prune_at: float | None = None


def ide_target_takes_lease(target: Any) -> bool:
    """True only for a job's or a Session's own Kubernetes workspace Pod.

    Read with ``getattr``: callers (and tests) pass targets that do not carry
    every field of ``IdeProxyTarget``.
    """
    return (
        getattr(target, "backend", None) == "k8s"
        and getattr(target, "scope", None) == "workspace_container"
        and getattr(target, "owner_kind", None) in {"job", "thread"}
    )


def ide_target_runtime_incarnation(target: Any) -> str | None:
    """The attested Pod's UID (``identity[2]``) of a target that takes a lease."""
    if not ide_target_takes_lease(target):
        return None
    try:
        return str(UUID(str(target.identity[2])))
    except (AttributeError, IndexError, TypeError, ValueError):
        return None


async def _prune_if_due(pool: Any) -> None:
    """Prune long-ended leases at most once an hour per process."""
    global _last_prune_at
    now = time.monotonic()
    if _last_prune_at is not None and now - _last_prune_at < PRUNE_INTERVAL_SECONDS:
        return
    _last_prune_at = now
    try:
        await prune_access_leases(pool)
    except Exception as exc:
        logger.debug("Pruning ended IDE access leases failed: %s", exc)


class IdeAccessLease:
    """One IDE WebSocket's lease on its job's or Session's workspace Pod."""

    def __init__(
        self,
        pool: Any,
        *,
        owner_id: str,
        owner_kind: Literal["job", "thread"] = "job",
        runtime_incarnation: str | None,
    ):
        self._pool = pool
        self._owner_id = owner_id
        self._owner_kind = owner_kind
        self._runtime_incarnation = runtime_incarnation
        self._holder = "ws:" + uuid4().hex
        self._lease_id: str | None = None
        self._closed = False
        self._warned = False

    @property
    def lease_id(self) -> str | None:
        """The lease's id once taken; None when it could not be written."""
        return self._lease_id

    async def open(self) -> None:
        """Take the lease; also prunes ended leases once an hour."""
        try:
            await self._acquire_unless_closed()
        except Exception as exc:
            self._log_failure("open", exc)
        await _prune_if_due(self._pool)

    async def beat(self) -> None:
        """Renew the lease; take it again when it ran out or was never taken."""
        if self._closed:
            return
        try:
            if self._lease_id is not None and await renew_access_lease(
                self._pool, self._lease_id
            ):
                return
            await self._acquire_unless_closed()
        except Exception as exc:
            self._log_failure("beat", exc)

    async def close(self) -> None:
        """Close the lease once; a second call does nothing."""
        if self._closed:
            return
        self._closed = True
        if self._lease_id is None:
            return
        try:
            await close_access_lease(self._pool, self._lease_id)
        except Exception as exc:
            self._log_failure("close", exc)

    async def _acquire_unless_closed(self) -> None:
        # A beat that overlaps close() must not revive the lease: check before
        # the acquire, and close again what an acquire in flight re-opened.
        if self._closed:
            return
        lease_id = await acquire_access_lease(
            self._pool,
            owner_kind=self._owner_kind,
            owner_id=self._owner_id,
            access_kind="ide",
            holder=self._holder,
            runtime_incarnation=self._runtime_incarnation,
        )
        if self._closed:
            await close_access_lease(self._pool, lease_id)
            return
        self._lease_id = lease_id

    def _log_failure(self, action: str, exc: Exception) -> None:
        log = logger.debug if self._warned else logger.warning
        self._warned = True
        log(
            "IDE access lease %s failed for %s %s; the IDE goes on: %s",
            action,
            self._owner_kind,
            self._owner_id,
            exc,
        )
