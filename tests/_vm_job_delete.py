"""The Delete of a VM Job in tests about its steps, up to the row.

The VMs of these tests were recorded and have no charge. PostgreSQL has no proof
for such a VM. So the Delete would refuse before it takes anything
(``job_delete_check``), and at the end the row would not go.
"""

from __future__ import annotations

from unittest.mock import AsyncMock

from orchestrator.services import job_delete_check


def the_row_may_go(db, monkeypatch) -> AsyncMock:
    """Leave both out. Returns what is called instead of the row's own Delete."""
    row = AsyncMock(return_value=True)
    monkeypatch.setattr(db, "delete_job", row)
    monkeypatch.setattr(
        job_delete_check, "refuse_a_delete_that_cannot_finish", AsyncMock()
    )
    return row
