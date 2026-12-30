"""May this person make a new connector (the ``create_datasources`` grant)?

Asked where a request turns what a person entered into a new connector:
``services.datasources.create_datasource`` and a project's knowledge
repository given as an address with a token
(``services.project_provisioning.plan_external_kb_vault``).

It is not asked in the store. SRW writes connectors of its own there (a
project's knowledge base and memories, cloud folders, the session outbox), and
those must appear whether or not their owner may create one. Changing,
attaching and deleting a connector never asks either.
"""

from __future__ import annotations

import logging
from typing import Any

from fastapi import HTTPException

from orchestrator.security.access import user_visible_project_ids

logger = logging.getLogger(__name__)

#: A plain string: the Cockpit shows a refusal's ``detail`` only if it is one.
CREATE_CONNECTORS_REFUSED = (
    "Creating connectors requires the 'create_datasources' capability grant. "
    "Ask an administrator to grant it (Settings → Grants)."
)


async def require_connector_creation(user: dict[str, Any] | None, store: Any) -> None:
    """403 unless ``user`` may create connectors. No user, or a failed read,
    is a no."""
    if user is None or not await _may_create(user, store):
        raise HTTPException(status_code=403, detail=CREATE_CONNECTORS_REFUSED)


async def _may_create(user: dict[str, Any], store: Any) -> bool:
    try:
        # The projects ``my_capabilities`` resolves with ("all": an admin).
        visible = await user_visible_project_ids(user, store)
    except Exception:
        logger.exception("project read for create_datasources failed; denying create")
        return False
    project_ids = [] if visible == "all" else [str(p) for p in visible]
    return await store.user_can_create_datasource(user, project_ids)
