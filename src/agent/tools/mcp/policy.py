"""One connector's short-lived authority, shared by a runtime and its children."""

from __future__ import annotations

import asyncio
import math
import os
import time

import httpx

from shared.mcp_selection import MAX_AGE, checked_selection


async def read_selection(binding):
    base = os.getenv("ORCHESTRATOR_URL", "http://localhost:8085").rstrip("/")
    async with httpx.AsyncClient(timeout=3, trust_env=False) as client:
        response = await client.post(
            base + "/api/agents/mcp/selection",
            headers={
                "X-Internal-Key": os.getenv("MCP_INTERNAL_KEY", ""),
                "X-SRW-MCP-Binding": binding,
            },
        )
        response.raise_for_status()
        return response.json()


class Selection:
    def __init__(self, ds):
        self.binding = ds.get("selection_handle")
        # Only local configurations pre-dating orchestrator delivery have no
        # policy fields. Missing rows on the wire are explicit null.
        self.local = not any(
            k in ds
            for k in ("tool_selection", "selection_handle", "selection_expires_at")
        )
        self.deadline = math.inf if self.local else 0
        self.minimum_revision = 0
        self.revision = 0
        self.names = None
        self.lock = asyncio.Lock()
        if not self.local:
            self.accept(ds, time.monotonic())

    def invalidate(self, revision):
        # A concurrent refresh may still be returning a pre-commit snapshot.
        if revision > max(self.revision, self.minimum_revision):
            self.minimum_revision = revision
            self.deadline = 0

    def accept(self, data, started):
        try:
            policy = checked_selection(data["tool_selection"])
            expiry = float(data["selection_expires_at"])
            # Bound both wall-clock skew and elapsed transport time. Never
            # start a new budget on receipt of a reply.
            now = time.monotonic()
            deadline = min(started + MAX_AGE, now + expiry - time.time() - 1)
            if (
                not math.isfinite(expiry)
                or deadline <= now
                or policy["revision"] < max(self.revision, self.minimum_revision)
            ):
                return False
            names = None if policy["mode"] == "all" else frozenset(policy["names"])
            if self.revision == policy["revision"] and self.names != names:
                return False
        except (ValueError, TypeError, KeyError, OverflowError):
            return False
        self.revision = policy["revision"]
        self.names = names
        self.deadline = deadline
        return True

    def allows(self, name):
        return time.monotonic() < self.deadline and (
            self.names is None or name in self.names
        )

    async def refresh(self):
        if self.local:
            return True
        if not self.binding:
            return False
        async with self.lock:
            started = time.monotonic()
            try:
                async with asyncio.timeout(4):
                    data = await read_selection(self.binding)
                if self.accept(data, started):
                    return True
                self.deadline = 0
            except httpx.HTTPStatusError as exc:
                if exc.response.status_code < 500:
                    self.deadline = 0
            except (TimeoutError, httpx.HTTPError, ValueError):
                pass
            return False
