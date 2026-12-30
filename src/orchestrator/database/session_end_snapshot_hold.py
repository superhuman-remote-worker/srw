"""The hold an ending stateless Session has on its workspace's cleanup intent.

End of a stateless Session writes its pending marker and, in the same
transaction, admits the cleanup intent of its Pod. Only then does it stop the
Pod's residents and its shell, and for a Session without a volume it reads the
home folder out of the Pod and records that snapshot. The background clean-up
(the lifecycle tick's replay of pending cleanup intents) must leave the Pod
alone until End has all of that: the Pod is the only thing that can give it.

:func:`session_end_cleanup_hold_sql` is TRUE for such an unsettled
``thread``/``workspace_container`` intent until

* the residents and the shell are retired, and
* the snapshot is recorded (``_snapshot_restore_required``), or none is needed:
  the End is permanent, or the home folder is on a volume (``k8s-pvc:``). A
  backing that is missing or malformed needs one. An intent that carries the
  proof itself (``snapshot_restore_required``: an idle release admits its
  intent only after the snapshot is verified) has it.

Unlike the hold of a finished job (``job_end_snapshot_hold``) it has no time
limit. A job's end has one request that reads; an End that failed or died is
taken up by the detector's settlement sweep, which stops the shell and reads
the home folder again. A Pod whose snapshot keeps failing therefore stays,
until it has one, stops, or a person deletes the Session.

The hold ends with its Pod, which is not in the database: once the cluster
reports this exact Pod as stopped, its emptyDir is gone and keeping the object
only blocks its node's drain. The clean-up therefore asks the cluster about
the held intents (``list_session_end_held_workspace_cleanup_intents``), a page
at each pass. A Pod it cannot read, or that is not there, stays held. So does
one whose End is at work right now (it owns the Session's workspace lock): it
may have read the home folder already and only has to record it. An End that was
cut off there left its archive in the store, where the next one finds it. The
clean-up therefore asks the store for exactly that archive
(:func:`session_end_snapshot_generation`), and a stopped Pod stays while it is
there, or while the store does not answer.

The clean-up's list leaves a held intent out, and its guarded reconcile reads
the same predicate, and the Pod, again under the mutation guard. End, Delete
and Resume reconcile their own intent without asking.

Standard library only, as its twin for jobs.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from typing import Any
from uuid import UUID, uuid5

_SQL_ALIAS = re.compile(r"^[a-z_][a-z0-9_]*$")
_SESSION = "ending_session"


def _plain_alias(alias: str) -> str:
    if not isinstance(alias, str) or _SQL_ALIAS.fullmatch(alias) is None:
        raise ValueError("session-end snapshot hold alias must be a plain SQL name")
    return alias


def pod_has_the_only_copy(metadata: Mapping[str, Any]) -> bool:
    """Whether the workspace of this Session is a Pod without a volume."""

    binding = metadata.get("_workspace_binding")
    return isinstance(binding, Mapping) and str(binding.get("backing_id")).startswith(
        "k8s-pod:"
    )


def session_end_needs_snapshot_sql(thread: str) -> str:
    """SQL that is TRUE while the pending End of the Session ``thread`` still
    needs a snapshot of its home folder; never NULL."""

    row = _plain_alias(thread)
    return (
        f"(COALESCE({row}.metadata -> '_stateless_workspace_retirement_pending' "
        "= 'true'::jsonb, FALSE) AND NOT COALESCE("
        f"{row}.metadata #> '{{_stateless_claim_retirement,permanent}}' "
        "= 'true'::jsonb, FALSE) AND NOT COALESCE("
        f"{row}.metadata #>> '{{_workspace_binding,backing_id}}' "
        "LIKE 'k8s-pvc:%', FALSE) AND NOT COALESCE("
        f"{row}.metadata #> '{{workspace_container,_snapshot_restore_required}}' "
        "= 'true'::jsonb, FALSE))"
    )


def session_end_cleanup_hold_sql(alias: str) -> str:
    """SQL that is TRUE while an ending Session holds the cleanup intent
    ``alias``; never NULL."""

    intent = _plain_alias(alias)
    marker = f"{_SESSION}.metadata #> '{{_stateless_claim_retirement"
    return (
        f"({intent}.owner_kind = 'thread' "
        f"AND {intent}.scope = 'workspace_container' "
        f"AND {intent}.settled_at IS NULL "
        f"AND EXISTS (SELECT 1 FROM threads AS {_SESSION} "
        f"WHERE {_SESSION}.id = {intent}.owner_id "
        f"AND {_SESSION}.execution_lane = 'stateless' "
        f"AND {_SESSION}.metadata -> '_stateless_workspace_retirement_pending' "
        "= 'true'::jsonb "
        f"AND {_SESSION}.metadata #>> "
        "'{_stateless_claim_retirement,runtime_incarnation}' "
        f"= {intent}.runtime_incarnation::text "
        f"AND (NOT COALESCE({marker},residents_retired}}' = 'true'::jsonb, FALSE) "
        f"OR NOT COALESCE({marker},remote_retired}}' = 'true'::jsonb, FALSE) "
        f"OR (NOT {intent}.snapshot_restore_required "
        f"AND {session_end_needs_snapshot_sql(_SESSION)}))))"
    )


def session_end_snapshot_name(
    thread_id: UUID, *, terminal_token: int | str, runtime_incarnation: str
) -> str:
    """The name of the snapshot that the End ``terminal_token`` stores of the
    Pod ``runtime_incarnation``: the same for each try, so that an End that was
    cut off finds it in the store."""

    return str(
        uuid5(
            thread_id,
            f"srw:session-end-terminal-snapshot:v1:{terminal_token}:"
            f"{runtime_incarnation}",
        )
    )


def session_end_snapshot_generation(
    thread_id: str, metadata: Mapping[str, Any]
) -> str | None:
    """The name under which the pending End of this Session stores its snapshot,
    as that End computes it. None if it needs none (the End is permanent, the
    home folder is on a volume) or has nothing to name one with."""

    marker = metadata.get("_stateless_claim_retirement")
    binding = metadata.get("_workspace_binding")
    if not isinstance(marker, Mapping) or marker.get("permanent") is True:
        return None
    if isinstance(binding, Mapping) and str(binding.get("backing_id")).startswith(
        "k8s-pvc:"
    ):
        return None
    token, runtime = marker.get("terminal_token"), marker.get("runtime_incarnation")
    if type(token) is not int or token <= 0 or not isinstance(runtime, str):
        return None
    return session_end_snapshot_name(
        UUID(thread_id), terminal_token=token, runtime_incarnation=runtime
    )
