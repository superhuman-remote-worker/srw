"""An in-memory stand-in for the rows of ``agent_memories``.

The same conditional mirror write as the real table (proven in
``test_agent_memories_real_postgres.py``), for tests of the services above it.
"""

from __future__ import annotations

from datetime import datetime, timezone
from uuid import uuid4

NOW = datetime(2026, 12, 28, tzinfo=timezone.utc)


class MemoryRows:
    """The store methods the memory services call. Mix into a test's store."""

    def __init__(self) -> None:
        self.rows: dict[str, dict] = {}
        self.paused: set[str] = set()

    def _add(self, memory_id, project_id, name, path, user_id=None) -> dict:
        row = {
            "id": str(memory_id),
            "project_id": str(project_id),
            "user_id": user_id,
            "name": name,
            "path": path,
            "content": "",
            "blob_sha": None,
            "commit_sha": None,
            "repository_id": None,
            "branch": None,
            "last_writer": None,
            "created_by": None,
            "created_at": NOW,
            "updated_at": NOW,
            "deleted_at": None,
            "clear_file_at": None,
        }
        self.rows[row["id"]] = row
        return dict(row)

    def _own(self, user_id) -> dict | None:
        return next((r for r in self.rows.values() if r["user_id"] == user_id), None)

    # -- the rows

    async def get_memory(self, memory_id):
        row = self.rows.get(str(memory_id))
        return dict(row) if row else None

    async def find_memory(self, project_id, ref):
        for row in self.rows.values():
            if row["project_id"] != str(project_id) or row["user_id"]:
                continue
            if row["deleted_at"] is None and (
                row["id"] == ref or row["name"].lower() == ref.lower()
            ):
                return dict(row)
        return None

    async def create_memory(self, memory_id, *, project_id, name, path, created_by):
        if await self.find_memory(project_id, name):
            return None
        return self._add(memory_id, project_id, name, path)

    async def delete_memory(self, memory_id):
        row = self.rows.get(str(memory_id))
        if row is None or row["deleted_at"] or row["user_id"]:
            return False
        row.update(
            deleted_at=NOW,
            clear_file_at=NOW,
            content="",
            blob_sha=None,
            commit_sha=None,
        )
        return True

    async def write_memory(self, memory_id, *, expected_blob, **fields):
        row = self.rows.get(str(memory_id))
        if row is None or row["deleted_at"] or row["blob_sha"] != expected_blob:
            return False
        writer = fields.pop("last_writer")
        row.update(fields)
        if writer is not None:
            row["last_writer"] = writer
        return True

    # -- files of deleted memories

    async def clear_file_of_deleted_memory(self, memory_id):
        row = self.rows.get(str(memory_id))
        if row is not None and row["deleted_at"]:
            row["clear_file_at"] = NOW

    async def claim_deleted_memory(self):
        for row in self.rows.values():
            if row["clear_file_at"] == NOW:
                row["clear_file_at"] = datetime.max.replace(tzinfo=timezone.utc)
                return dict(row)
        return None

    async def deleted_memory_file_is_gone(self, memory_id, claimed):
        row = self.rows[str(memory_id)]
        if row["clear_file_at"] == claimed:
            row["clear_file_at"] = None

    # -- a person's own

    async def get_own_memory(self, user_id):
        row = self._own(user_id)
        return dict(row) if row else None

    async def ensure_own_memory(self, user_id, project_id, path):
        row = self._own(user_id)
        if row is None:
            return self._add(uuid4(), project_id, "Personal", path, user_id)
        row["project_id"] = str(project_id)
        return dict(row)

    async def get_memory_paused(self, user_id):
        return user_id in self.paused

    async def set_memory_paused(self, user_id, paused):
        (self.paused.add if paused else self.paused.discard)(user_id)
        return paused
