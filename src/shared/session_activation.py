"""Non-credential binding of a Sessions opening to its original owner."""

import hashlib
import json
from uuid import UUID


def activation_owner(
    thread_id: UUID | str,
    *,
    lease_token: int | None = None,
    agent_id: UUID | str | None = None,
    pod_uid: str | None = None,
    runtime_generation: UUID | str | None = None,
    runtime_attach_token: UUID | str | None = None,
) -> str:
    """Compare a journal opening against the live, locked owner tuple.

    The hash is public. It does not grant authority to execute or submit.
    Never put the underlying runtime attach token in a client-visible event.
    """
    pinned = (agent_id, pod_uid, runtime_generation, runtime_attach_token)
    if type(lease_token) is int and lease_token > 0 and not any(pinned):
        owner = ["stateless", str(thread_id), lease_token]
    elif lease_token is None and all(pinned):
        owner = ["pinned", str(thread_id), *map(str, pinned)]
    else:
        raise ValueError("Missing or ambiguous session activation owner")
    return hashlib.sha256(json.dumps(owner, separators=(",", ":")).encode()).hexdigest()
