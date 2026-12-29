"""The mark of a Job's VM that is being replaced, in ``context.vm``.

While it is there the old VM may still run. The dispatcher works it off until
the old VM is proven gone and its disk is free (``vm_provisioning_cleanup``).
Until then nobody starts the Job, and nobody drops the VM's record. The VM of an
open wake is not meant: the wake decides about it.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any


def vm_replacement_open(vm: Mapping[str, Any]) -> bool:
    return vm.get("retirement_cleanup_pending") is True and not vm.get(
        "idle_wake_operation_id"
    )


def vm_replacement_open_sql(context_expression: str) -> str:
    vm = f"({context_expression})->'vm'"
    return (
        f"(COALESCE({vm}->'retirement_cleanup_pending'='true'::jsonb, FALSE) "
        f"AND {vm}->>'idle_wake_operation_id' IS NULL)"
    )
