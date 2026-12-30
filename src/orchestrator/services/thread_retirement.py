"""Thread End and stateless/pinned retirement application operations."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass
from datetime import datetime
from functools import partial
import json
import logging
import os
import re
import time
from typing import Any, Literal
from uuid import UUID

from fastapi import HTTPException
import httpx

from orchestrator.database.postgres import (
    CloudFilesNotUploaded,
    OfficerPostLifecycleConflict,
    SessionMemoryEffectsPending,
)
from orchestrator.database.session_end_snapshot_hold import session_end_snapshot_name
from orchestrator.database.unsaved_workspace import unsaved_workspace_record
from orchestrator.services import (
    officer_post_lifecycle as officer_post_lifecycle_service,
)
from orchestrator.services.cloud import SessionFolderHandle
from orchestrator.services.cloud.errors import FeatureNotAvailable
from orchestrator.services.cloud_mount_sidecar import recorded_sidecar_plan
from orchestrator.services.cloud_stage_authority import (
    _capture_cloud_stage_authority,
    _retirement_stage_event_from_receipt as retirement_stage_event_from_receipt,
)
from orchestrator.services.container_idle_settings import container_idle_wait_seconds
from orchestrator.services.container_provisioner import (
    WORKSPACE_RUNTIME_INCARNATION_KEY,
    WorkspaceCleanupOutcome,
    WorkspaceRuntimeAuthorityError,
    WorkspaceStillRuns,
)
from orchestrator.services.managed_repository_authority import (
    revoke_and_delete_managed_repository,
)
from orchestrator.services.pinned_retirement import PinnedRetirementOperations
from orchestrator.services.pinned_k8s_effect import PINNED_AUTHORITY_FINALIZER
from orchestrator.services.session_provisioner import ensure_session_workspace
from orchestrator.services.session_vm_disk_delete import (
    is_what_was_looked_at,
    leave_a_found_disk,
    refuse_over_a_found_disk,
    vm_changed_meanwhile,
    wait_for_the_vm_of_a_found_disk,
    wait_for_the_vm_of_a_wake,
)
from orchestrator.services.session_workspace_view import (
    REASON_VOLUME_REPLACED,
    released_pod_of_a_wake,
)
from orchestrator.services.snapshot_service import snapshot_limit_seconds
from orchestrator.services.stateless_workspace_gate import (
    declared_thread_workspace_backend,
    stateless_session_workspace_check,
    thread_metadata_object,
)
from orchestrator.services.workspace_lifecycle import WorkspaceOwner
from orchestrator.services.workspace_suspension import (
    WORKSPACE_SNAPSHOT_RESTORE_REQUIRED_KEY,
)
from orchestrator.services.unsaved_workspace import (
    KEPT,
    KEPT_ACTION,
    RELEASED,
    discard_unsaved_workspace,
    release_finished_job_workspace,
)
from orchestrator.services.vm_thread_legacy_absence import (
    VM_TAKES_DISK_ALONG_MESSAGE,
    job_without_failed_vm,
    settle_legacy_failed_vm_absence,
)
from orchestrator.services.job_vm_final_save import (
    JobVMCleanupStuck,
    JobVMSaveDue,
    admit_job_disk_purge,
    free_ended_job_vm,
    only_the_archive_has_the_vm,
    purge_job_vm_disk,
    replace_stuck_job_vm_cleanup,
    say_that_a_disk_is_left,
)
from orchestrator.services.job_delete_check import (
    first_vm_is_given_up,
    has_no_charge,
    vm_in_use,
    vm_was_never_sent_for,
)
from orchestrator.services.session_vm_final_save import (
    SessionDiskStillGoes,
    SessionVMSaveDue,
    a_person_ends_it,
    delete_the_archive_of_the_end,
    accepted_deletes,
    give_the_files_up,
    held_as,
    held_end,
    why_it_is_held,
)
from orchestrator.services.vm_provisioner import VMTeardownUnproven
from orchestrator.services.vm_rootdisk_use import was_only_found
from orchestrator.services.vm_workspace_recovery_store import (
    VM_RECYCLE_SOURCES,
    WAITING_JOB_STATUSES,
    acquire_vm_cleanup_permit,
    vm_cleanup_kwargs,
    completed_cleanup_outcome,
    complete_vm_cleanup_permit,
)
from shared.pinned_session_identity import PinnedSessionBinding
from shared.run_queue import STATE_LEASED, queue_state_for
from shared.runtime.services.cloud_mount import (
    UNSENT_FILES_DIR,
    mount_state_name,
    mount_state_names,
)
from shared.runtime.services.cloud_mount.pending_uploads import with_put_aside
from shared.vm_resource_admission import ResourceAdmissionError
from shared.workspace_disk import (
    RESTORE_VOLUME_MISSING_KEY,
    volume_from_backing,
    volume_uid_from_backing,
)

_ROW_ID = re.compile(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}")


@dataclass(frozen=True, slots=True)
class ThreadRetirementDependencies:
    """Application state and explicit cross-domain lifecycle ports."""

    store: Any
    agent_provisioner: Any
    persistent_provisioner: Any
    container_provisioner: Any
    vm_provisioner: Any
    recovery_store: Any
    docker_provisioner: Any
    workspace_suspension_service: Any
    snapshot_service: Any
    gitea_client: Any
    main_cloud_router: Any
    pinned_retirement: PinnedRetirementOperations
    build_agent_cloud_mount: Callable[..., Awaitable[Any]]
    get_container_context: Callable[[dict[str, Any]], Any]
    get_vm_context: Callable[[dict[str, Any]], Any]
    vm_needs_release: Callable[..., bool]
    thread_uses_pinned_execution: Callable[[Any], bool]
    threads_suspending: set[str]
    require_stateless_end_workspace: Callable[..., Any]
    decommission_officer_post: Callable[..., Awaitable[Any]]
    conclude_conference_if_any: Callable[..., Awaitable[None]]
    logger: logging.Logger
    #: The vector store, for the deleted session's citation layer.
    vector_db: Any = None


async def thread_turn_in_flight(
    thread: dict[str, Any],
    *,
    dependencies: ThreadRetirementDependencies,
) -> bool:
    """Return idle only after the exact pinned runtime attests it.

    A recycled Pod IP, an old replica, or a failed probe is not an idle
    observation.  Unknown therefore fails closed as ``True``; callers may use
    force-End when they intentionally accept that uncertainty.
    """

    postgres_db = dependencies.store

    agent_id = thread.get("agent_id")
    if not agent_id:
        return False
    try:
        context = thread.get("runtime_retirement_context") or {}
        if isinstance(context, str):
            context = json.loads(context)
        retirement_token = str(thread.get("runtime_retirement_token") or "")
        if retirement_token and isinstance(context, Mapping):
            captured_agent = context.get("agent")
            if not isinstance(captured_agent, Mapping):
                return True
            captured_agent_pod = context.get("agent_pod")
            if not isinstance(captured_agent_pod, Mapping):
                return True
            binding = PinnedSessionBinding(
                thread_id=str(thread.get("id") or context.get("thread_id") or ""),
                runtime_generation=str(
                    thread.get("runtime_generation") or context.get("generation") or ""
                ),
                agent_id=str(captured_agent.get("id") or ""),
                runtime_attach_token=str(context.get("runtime_attach_token") or ""),
                agent_hostname=str(captured_agent.get("hostname") or ""),
                pod_namespace=str(captured_agent_pod.get("namespace") or ""),
                pod_uid=str(captured_agent.get("pod_uid") or ""),
                pod_ip=str(captured_agent.get("pod_ip") or ""),
                pod_port=int(captured_agent.get("pod_port") or 8001),
                agent_status=str(captured_agent.get("status") or ""),
            )
        else:
            generation = str(thread.get("runtime_generation") or "")
            thread_id = str(thread.get("id") or "")
            if not generation or not thread_id:
                return True
            binding = await postgres_db.get_pinned_session_binding(
                thread_id,
                expected_runtime_generation=generation,
            )
            if binding is None or binding.agent_id != str(agent_id):
                return True
        url = f"http://{binding.pod_ip}:{binding.pod_port}/session/status"
        async with httpx.AsyncClient(timeout=3.0) as client:
            response = await client.post(
                url,
                json={
                    "session_identity_fingerprint": (
                        binding.session_identity_fingerprint
                    )
                },
            )
        if response.status_code != 200:
            return True
        payload = response.json()
        if not (
            isinstance(payload, Mapping)
            and payload.get("recipient_verified") is True
            and payload.get("session_identity_fingerprint")
            == binding.session_identity_fingerprint
            and str(payload.get("thread_id") or "") == binding.thread_id
            and isinstance(payload.get("turn_in_flight"), bool)
        ):
            return True

        if retirement_token:
            current = await postgres_db.get_thread(binding.thread_id)
            current_context = (current or {}).get("runtime_retirement_context") or {}
            if isinstance(current_context, str):
                current_context = json.loads(current_context)
            if not (
                current
                and str(current.get("runtime_generation") or "")
                == binding.runtime_generation
                and str(current.get("runtime_retirement_token") or "")
                == retirement_token
                and isinstance(current_context, Mapping)
                and str(current_context.get("runtime_attach_token") or "")
                == binding.runtime_attach_token
                and str((current_context.get("agent") or {}).get("id") or "")
                == binding.agent_id
            ):
                return True
        else:
            current_binding = await postgres_db.get_pinned_session_binding(
                binding.thread_id,
                expected_runtime_generation=binding.runtime_generation,
            )
            if (
                current_binding is None
                or current_binding.target_key != binding.target_key
            ):
                return True
        return payload["turn_in_flight"]
    except Exception:
        return True


async def _exact_stopped_pinned_agent_for_normal_end(
    thread: Mapping[str, Any], *, dependencies: ThreadRetirementDependencies
) -> bool:
    """Admit normal End only for a DB-bound, protected, terminal exact Pod.

    This proves the agent process stopped, not that workspace-local writers
    stopped. The authorized retirement still needs its usual local-zero receipt.
    An absent Pod alone never supplies this pre-authorization proof.
    """

    store = dependencies.store

    async def target(row: Mapping[str, Any]) -> tuple[str, ...] | None:
        thread_id = str(row.get("id") or "")
        generation = str(row.get("runtime_generation") or "")
        agent_id = str(row.get("agent_id") or "")
        token = str(row.get("runtime_retirement_token") or "")
        if not thread_id or not generation or not agent_id:
            return None
        if not token:
            binding = await store.get_pinned_session_binding(
                thread_id, expected_runtime_generation=generation
            )
            if (
                binding is None
                or binding.agent_id != agent_id
                or binding.runtime_attach_token
                != str(row.get("runtime_attach_token") or "")
            ):
                return None
            return (
                thread_id,
                generation,
                "",
                agent_id,
                binding.runtime_attach_token,
                binding.agent_hostname,
                binding.pod_namespace,
                binding.pod_uid,
            )

        context = row.get("runtime_retirement_context") or {}
        if isinstance(context, str):
            try:
                context = json.loads(context)
            except (TypeError, ValueError):
                return None
        if not isinstance(context, Mapping):
            return None
        agent = context.get("agent")
        pod = context.get("agent_pod")
        if not isinstance(agent, Mapping) or not isinstance(pod, Mapping):
            return None
        attach_token = str(context.get("runtime_attach_token") or "")
        name = str(agent.get("hostname") or "")
        namespace = str(pod.get("namespace") or "")
        pod_uid = str(agent.get("pod_uid") or "")
        if not all((attach_token, name, namespace, pod_uid)) or not (
            str(context.get("thread_id") or "") == thread_id
            and str(context.get("generation") or "") == generation
            and str(context.get("agent_id") or "") == agent_id
            and str(agent.get("id") or "") == agent_id
            and str(pod.get("pod_name") or "") == name
            and str(pod.get("pod_uid") or "") == pod_uid
            and str(pod.get("protection_protocol") or "") == "finalizer_v1"
            and (
                "runtime_attach_token" not in row
                or str(row.get("runtime_attach_token") or "") == attach_token
            )
        ):
            return None
        current_agent = await store.get_agent(agent_id)
        if not current_agent or not (
            str(current_agent.get("thread_id") or "") == thread_id
            and str(current_agent.get("hostname") or "") == name
            and str(current_agent.get("pod_uid") or "") == pod_uid
        ):
            return None
        return (
            thread_id,
            generation,
            token,
            agent_id,
            attach_token,
            name,
            namespace,
            pod_uid,
        )

    try:
        expected = await target(thread)
        if expected is None:
            return False
        _, _, _, _, _, name, namespace, pod_uid = expected
        state, pod = await dependencies.agent_provisioner.observe_agent_pod_exact(
            name, expected_pod_uid=pod_uid, namespace=namespace
        )
        if state != "exact_terminal" or pod is None:
            return False
        if str(getattr(getattr(pod, "status", None), "phase", "") or "") not in {
            "Succeeded",
            "Failed",
        }:
            # A Running Pod can briefly have terminated container statuses
            # before a restart. Only a terminal Pod phase is non-restarting.
            return False
        finalizers = getattr(getattr(pod, "metadata", None), "finalizers", None) or []
        if PINNED_AUTHORITY_FINALIZER not in finalizers:
            return False
        current = await store.get_thread(expected[0])
        return bool(current is not None and await target(current) == expected)
    except Exception:
        return False


def stateless_retirement_marker(thread: dict[str, Any]) -> dict[str, Any]:
    from shared.session_retirement import stateless_retirement_authority

    marker = stateless_retirement_authority(thread_metadata_object(thread))
    if marker is None:
        raise RuntimeError("stateless retirement marker is absent")
    return marker


def idle_release_stop_reason(thread: Mapping[str, Any] | None) -> str:
    """Why a pending idle release of ``thread`` is no longer its own to go on.

    ``taken_over`` once End or Delete owns the Session: the thread is gone or
    ``ended``, or its pending marker says ``ended``. Otherwise
    ``person_acted``: the release was cancelled before its mark and the
    Session is as it was.
    """

    from shared.session_retirement import stateless_retirement_authority

    if thread is None or thread.get("status") == "ended":
        return "taken_over"
    try:
        marker = stateless_retirement_authority(thread_metadata_object(dict(thread)))
    except RuntimeError:
        marker = None
    if marker is not None and (marker.get("disposition") or "ended") != "suspended":
        return "taken_over"
    return "person_acted"


class SessionFilesLost(HTTPException):
    """End's refusal once the Pod of a Session without a volume is gone, or has
    stopped, and no snapshot of its home folder is recorded or, before the
    clean-up, in the store. No later End finds the files either; only a Delete
    gets past it."""

    def __init__(self) -> None:
        super().__init__(
            503, detail="Required emptyDir snapshot was not durably captured"
        )


def session_workspace_lifecycle_busy() -> HTTPException:
    """End's retryable refusal while other work owns the Session's workspace.

    End answers it when the workspace lifecycle lock stays held past End's
    wait, and while an idle release is settling its Pod. Nothing was
    written; the same End can be sent again.
    """
    return HTTPException(
        503,
        detail={
            "code": "session_workspace_lifecycle_busy",
            "message": "Workspace work is still owned; End was not accepted. Retry End.",
        },
        headers={"Retry-After": "1"},
    )


def session_is_ending() -> HTTPException:
    """Permanent delete's retryable refusal while an End of the Session goes on
    and its workspace is being cleaned up at this moment."""
    return HTTPException(
        409,
        detail={
            "code": "session_is_ending",
            "message": "This session is ending. Delete it again in a minute.",
        },
        headers={"Retry-After": "5"},
    )


def final_memory_extraction_pending() -> HTTPException:
    """Permanent delete's retryable refusal while the last turn's memory is saved."""
    return HTTPException(
        503,
        detail=(
            "Final-memory extraction is still pending; retry permanent deletion "
            "after it settles"
        ),
        headers={"Retry-After": "5"},
    )


#: ``threads.metadata`` key: the files that were not uploaded, by folder: an
#: End gave them up, or they were put aside in the home folder.
CLOUD_UPLOADS_LOST_KEY = "cloud_uploads_lost"


def refused_on_its_volume(metadata: Mapping[str, Any]) -> bool:
    """The cluster refused the Pod of a Resumed Session, and that has ended
    (``retained``): it cannot be resumed again, and the files of its earlier run
    are still on its volume."""
    settled = metadata.get("_stateless_workspace_retirement_settled")
    refused = settled.get("unpublished_creation") if isinstance(settled, dict) else None
    return isinstance(refused, dict) and "retained" in refused


def cloud_uploads_pending(
    uploading: list[dict[str, Any]],
    *,
    resumes: bool = False,
    record: list[dict[str, Any]] | None = None,
    stopped: bool = False,
    resumable: bool = True,
) -> HTTPException:
    """End waits: files written to a cloud folder are not uploaded yet. A
    Resume (``resumes``) first finishes the End it finds, and waits with it.

    A Delete also asks for the files on the thread's ``record``: it would remove
    them, and to wait changes nothing. ``stopped``: this Delete ended the Session
    to learn what is not uploaded. ``resumable``: to resume the Session is a way
    to keep them (not so: :func:`refused_on_its_volume`)."""
    asked = _asked_for(record or [], uploading)
    message = ["The session has been stopped for this."] if stopped else []
    if uploading or not asked:
        message.append(
            "This session was ended, and files in a cloud folder are not uploaded "
            "yet. Resume it again in a moment. To resume it without these files, "
            "end it first with force=true: they are listed then and may be lost."
            if resumes
            else "Files in a cloud folder are not uploaded yet. Try again in a "
            "moment, or end the session anyway with force=true: files that "
            "are not uploaded by then are listed and may be lost."
        )
    if asked:
        message.append(
            _what_a_delete_removes(asked, stopped=stopped, resumable=resumable)
        )
        message.append(
            "To delete the session anyway, use force=true. A turn that is running "
            "by then is stopped, and files that are not uploaded are lost."
        )
    return HTTPException(
        status_code=409,
        detail={
            "code": "cloud_uploads_pending",
            "message": " ".join(message),
            "folders": [*asked, *uploading],
            **({"stopped": True} if stopped else {}),
            **({} if resumable else {"resumable": False}),
        },
    )


def _asked_for(
    record: list[dict[str, Any]], uploading: Any = ()
) -> list[dict[str, Any]]:
    """The thread's record as a Delete asks for it: files in the home folder
    (``kept_in``), files that the next message uploads (``waits``), and files
    that nothing uploads any more (``given_up``). A folder that uploads again
    is not asked for twice."""
    names = {entry["folder"] for entry in uploading}
    return [
        entry
        if entry.get("kept_in") or entry.get("waits")
        else {**entry, "given_up": True}
        for entry in record
        if entry.get("kept_in") or entry.get("folder") not in names
    ]


def _what_a_delete_removes(
    asked: list[dict[str, Any]], *, stopped: bool = False, resumable: bool = True
) -> str:
    message: list[str] = []
    ways: list[str] = []
    waits = any(entry.get("waits") for entry in asked)
    if waits and resumable:
        message.append(
            "Files in a cloud folder are not uploaded yet: they are uploaded after "
            "the next message to the session once the cloud answers again."
        )
        ways.append("send that message")
    places = [entry["kept_in"] for entry in asked if entry.get("kept_in")]
    if places:
        named = ", ".join(places) if len(places) <= 3 else f"~/{UNSENT_FILES_DIR}"
        message.append(
            f"Files of a cloud folder that were not uploaded are in {named} in "
            "the session's home folder."
        )
        ways.append("copy them")
    if ways and resumable:
        resume = "resume the session" + ("" if stopped else " if it has ended")
        message.append(
            "A permanent delete removes them. To keep them, "
            f"{resume}, and {' or '.join(ways)}."
        )
    if any(entry.get("given_up") for entry in asked) or (waits and not resumable):
        message.append(
            "Some files were not uploaded, and the session will not upload them any "
            "more."
        )
    if not resumable:
        message.append(
            "A permanent delete removes them. The cluster refused this session's "
            "workspace, so it can't be resumed. Ask an administrator before you "
            "delete it."
        )
    return " ".join(message)


def _files_of_a_busy_session(
    metadata: Mapping[str, Any], message: str = "", *, resumable: bool = True
) -> dict[str, Any]:
    """What the refusal of a Delete over a turn says of files that were not
    uploaded: one ``force`` stops the turn and removes them."""
    asked = _asked_for(_lost_uploads_of(metadata))
    if not asked:
        return {"message": message} if message else {}
    said = [message] if message else []
    said.append(_what_a_delete_removes(asked, resumable=resumable))
    return {
        "message": " ".join(said),
        "folders": asked,
        **({} if resumable else {"resumable": False}),
    }


def _turn_in_flight(metadata: Mapping[str, Any] | None = None) -> HTTPException:
    """End waits for the turn of a pinned Session. ``metadata``: a Delete also
    names the files it would remove."""
    message = (
        "The agent is mid-turn on this session. Retry with force=true to end it anyway."
    )
    return HTTPException(
        status_code=409,
        detail={
            "code": "turn_in_flight",
            **_files_of_a_busy_session(metadata or {}, message),
        },
    )


async def _officer_jobs_in_flight(
    thread: Mapping[str, Any], *, store: Any
) -> list[dict[str, Any]]:
    """The jobs over which the stand-down of an Officer asks first."""
    override = thread_metadata_object(thread).get("config_override") or {}
    officer = override.get("officer") or {}
    if (
        thread.get("project_id") is None
        or not isinstance(officer, Mapping)
        or officer.get("enabled") not in (True, "true", "True", 1)
    ):
        return []
    return await store.officer_jobs_in_flight(
        str(thread["project_id"]), str(thread["id"])
    )


def _officer_jobs_and_files(
    jobs: list[dict[str, Any]], metadata: Mapping[str, Any]
) -> dict[str, Any]:
    """A Delete's question about the Officer's jobs also names the files it
    would remove: one ``force`` answers both."""
    answer = officer_post_lifecycle_service.officer_in_flight_decommission_response(
        {"in_flight_jobs": jobs}
    )
    files = _files_of_a_busy_session(metadata, answer["warning"])
    return {**answer, "warning": files["message"], "folders": files["folders"]}


def _put_aside(folders: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The files that were put aside in the home folder."""
    return [entry for entry in folders if entry.get("kept_in")]


def _still_there(folders: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The files that were not uploaded and that the home folder still has: put
    aside, or in the cache of a folder whose next client uploads them."""
    return [entry for entry in folders if entry.get("kept_in") or entry.get("waits")]


async def _record_lost_uploads(
    store: Any,
    thread_id: str,
    metadata: Mapping[str, Any],
    said: Any,
    *,
    uploaded: tuple[str, ...] | None = None,
    logger: logging.Logger,
) -> list[dict[str, Any]]:
    """Add what the residents' stage ``said`` was not uploaded (its proof, or
    its refusal) to the thread's list, and return that. What an earlier try or
    an idle release stopped is on it already, and nothing names it again: a file
    that was given up stays until a person resumes the ended Session
    (:func:`forget_given_up_uploads`), or its folder says that it uploaded
    everything after all (``uploaded``; None: the stage did not come through).
    What the home folder has is named as long as it is there: the stage says all
    of it. If it could not look, or somebody has looked since, it only adds.
    The folders are stopped already, so a store that does not answer is logged
    and never fails the End."""
    folders = list(said.lost_uploads)
    given_up = [entry for entry in folders if not entry.get("kept_in")]
    # A folder that is given up a second time has one entry.
    named_anew = mount_state_names(entry["folder"] for entry in given_up)
    named_anew |= mount_state_names(uploaded or ())
    # Nothing waits any more in a folder that was detached and put aside.
    moved = mount_state_names(entry["folder"] for entry in _put_aside(folders))
    listed = said.put_aside or {"listed_at": None, "folders": _put_aside(folders)}

    def change(known: list[dict[str, Any]], newest: bool) -> list[dict[str, Any]]:
        looked_at_all = uploaded is not None and newest

        def stays(entry: dict[str, Any]) -> bool:
            folder = mount_state_name(entry.get("folder") or "")
            if entry.get("waits") and (looked_at_all or folder in moved):
                return False
            return not entry.get("kept_in") and folder not in named_anew

        return [
            *filter(stays, known),
            *given_up,
            *with_put_aside(known, listed["folders"], newest=newest),
        ]

    before, after = await _change_lost_uploads(
        store, thread_id, metadata, change, logger, listed_at=listed["listed_at"]
    )
    if folders and after != before:
        logger.warning(
            "The workspace of thread %s stopped %d cloud folder(s) without %s of "
            "their upload(s)",
            thread_id,
            len(folders),
            sum(entry.get("count") or 0 for entry in folders),
        )
    return after


async def forget_given_up_uploads(
    store: Any, thread_id: str, metadata: Mapping[str, Any], logger: logging.Logger
) -> None:
    """The Session was ended, said what was not uploaded, and runs again. What
    its home folder has is still there: that is what it says now."""
    await _change_lost_uploads(
        store, thread_id, metadata, lambda known, _: _still_there(known), logger
    )


async def _change_lost_uploads(
    store: Any,
    thread_id: str,
    metadata: Mapping[str, Any],
    change: Callable[[list[dict[str, Any]], bool], list[dict[str, Any]]],
    logger: logging.Logger,
    *,
    listed_at: int | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """The thread's list before and after ``change``, kept if the store answers."""
    try:
        changed = await store.change_thread_cloud_uploads_lost(
            thread_id, change, listed_at=listed_at
        )
        if changed is not None:
            return changed
    except Exception:
        logger.warning(
            "Could not record the lost uploads of thread %s", thread_id, exc_info=True
        )
    known = _lost_uploads_of(metadata)
    return known, change(known, listed_at is not None)


def _lost_uploads_of(metadata: Mapping[str, Any]) -> list[dict[str, Any]]:
    """What was given up since the Session was last resumed, and what its home
    folder has."""
    record = metadata.get(CLOUD_UPLOADS_LOST_KEY)
    if not isinstance(record, Mapping) or not isinstance(record.get("folders"), list):
        return []
    return list(record["folders"])


def _names_lost_uploads(
    lost: list[dict[str, Any]] | None, *, permanent: bool
) -> dict[str, Any]:
    """What the answer of an End or a Delete says of them."""
    if permanent:
        # The home folder goes, too: no place is left, and nothing waits.
        lost = [
            {k: said for k, said in entry.items() if k not in ("kept_in", "waits")}
            for entry in lost or ()
        ]
    return {"lost_uploads": lost} if lost else {}


async def stateless_workspace_asleep_for(
    thread_id: str,
    workspace: Any,
    runtime_incarnation: Any,
    *,
    container_provisioner: Any,
) -> bool:
    """The Session's workspace is asleep for exactly ``runtime_incarnation``.

    An idle release's settle left it so: the record is ``suspended`` for that
    Pod with the restore marker, and the cleanup protocol settled that Pod's
    suspension. A provisioner that cannot read a settled suspension proves
    nothing asleep.
    """

    if not isinstance(runtime_incarnation, str) or not runtime_incarnation:
        return False
    if not (
        isinstance(workspace, Mapping)
        and workspace.get("status") == "suspended"
        and workspace.get("_snapshot_restore_required") is True
        and workspace.get("_runtime_incarnation") == runtime_incarnation
    ):
        return False
    read_settled = getattr(
        type(container_provisioner), "get_settled_workspace_suspension", None
    )
    if not callable(read_settled):
        return False
    settled = await read_settled(
        container_provisioner,
        WorkspaceOwner.session(thread_id),
        expected_runtime_incarnation=runtime_incarnation,
    )
    return isinstance(settled, dict)


async def _idle_release_is_settling(
    postgres_db: Any, thread_id: str, metadata: Mapping[str, Any]
) -> bool:
    """An idle release is settling its Pod: the pending marker is the
    release's, and the latest cleanup intent for the marker's Pod is its
    ``suspended`` intent, admitted but not settled (the Pod's delete is still
    running, or the settle stopped before it). Read under the workspace
    lifecycle lock, under which the release admits that intent."""

    from shared.session_retirement import stateless_retirement_authority

    try:
        marker = stateless_retirement_authority(metadata)
    except RuntimeError:
        return False
    if marker is None or marker.get("disposition") != "suspended":
        return False
    runtime = marker.get("runtime_incarnation")
    if not isinstance(runtime, str) or not runtime:
        return False
    read_intent = getattr(
        type(postgres_db), "get_managed_repository_workspace_cleanup_intent", None
    )
    if not callable(read_intent):
        return False
    intent = await read_intent(
        postgres_db,
        thread_id,
        owner_kind="thread",
        scope="workspace_container",
        runtime_incarnation=runtime,
    )
    return bool(
        isinstance(intent, Mapping)
        and intent.get("target_disposition") == "suspended"
        and intent.get("settled_at") is None
    )


async def _restore_need_not_finish_before_end(
    thread_id: str,
    *,
    workspace: Mapping[str, Any],
    binding: Any,
    pending_authority: Any,
    permanent: bool,
    container_provisioner: Any,
) -> bool:
    """A Session whose files wait in its snapshot, or on its volume, that End
    need not restore.

    Two shapes, both with the restore marker, no creation armed, and any
    pending retirement marker naming the same Pod:

    - asleep (:func:`stateless_workspace_asleep_for`): End and Delete retire
      the Pod as an absent Pod; its snapshot is the release's.
    - a permanent Delete of a Session whose restore into a new Pod has not
      finished: ``restoring`` (the Pod is published, its files are not
      extracted, or its volume is not attested), or ``ready`` with the
      marker, which a restore published before 2026-09-26 could leave and
      nothing now completes. The Delete gives the files up and retires that
      Pod as any other live Pod. The caller holds the lifecycle lock, so no
      restore is running beside it.

    Every other shape with the marker is restored first, as before.
    """

    runtime = workspace.get("_runtime_incarnation")
    if not isinstance(runtime, str) or not runtime:
        return False
    if isinstance(pending_authority, Mapping) and (
        pending_authority.get("runtime_incarnation") != runtime
    ):
        return False
    if permanent and workspace.get("status") in {"restoring", "ready"}:
        backing = binding.get("backing_id") if isinstance(binding, Mapping) else None
        return isinstance(backing, str) and backing.startswith(("k8s-pod:", "k8s-pvc:"))
    return await stateless_workspace_asleep_for(
        thread_id, workspace, runtime, container_provisioner=container_provisioner
    )


def _restore_stopped_without_its_volume(workspace: Any) -> str | None:
    """The released Pod whose restore waits for a volume that is gone.

    The restore is armed and asked for no Pod, and its missing volume is
    recorded (:meth:`~orchestrator.database.postgres.PostgresDB.
    record_stateless_restore_volume_missing`); Begin checks the same again
    under the row lock.
    """

    if not isinstance(workspace, Mapping):
        return None
    creation = workspace.get("_runtime_creation")
    missing = workspace.get(RESTORE_VOLUME_MISSING_KEY)
    if (
        not isinstance(creation, Mapping)
        or not isinstance(missing, Mapping)
        or creation.get("mode") != "restore"
        or creation.get("attempted") is not False
        or not isinstance(creation.get("replaces_uid"), str)
        or missing.get("replaces_uid") != creation["replaces_uid"]
    ):
        return None
    return creation["replaces_uid"]


def _soft_end_of_a_pod_already_retired(metadata: Mapping[str, Any]) -> bool:
    """A soft End without its volume that was cut off before its first proof.

    It names the released Pod, which an earlier sleep or End retired, so a
    Delete cannot retire that Pod again before this End is finished.
    """

    marker = metadata.get("_stateless_claim_retirement")
    workspace = metadata.get("workspace_container")
    binding = metadata.get("_workspace_binding")
    return bool(
        isinstance(marker, Mapping)
        and marker.get("permanent") is False
        and marker.get("remote_retired") is False
        and isinstance(marker.get("runtime_incarnation"), str)
        and isinstance(workspace, Mapping)
        and workspace.get("status") == "deleted"
        and workspace.get("_runtime_incarnation") is None
        and "_runtime_creation" not in workspace
        and isinstance(binding, Mapping)
        and volume_from_backing(binding.get("backing_id")) is not None
    )


async def _refused_restore_ended_without_its_volume(
    thread_id: str, metadata: Mapping[str, Any], *, container_provisioner: Any
) -> str | None:
    """The released Pod of a finished End through a refused restore, when the
    volume its files were on is gone: nothing is left to resume."""

    settled = metadata.get("_stateless_workspace_retirement_settled")
    if not isinstance(settled, Mapping):
        return None
    volume = volume_from_backing(settled.get("backing_id"))
    if volume is None:
        return None
    namespace, pvc_uid = volume
    if (
        await container_provisioner.saved_volume_state(
            WorkspaceOwner.session(thread_id), pvc_uid=pvc_uid, namespace=namespace
        )
        != "missing"
    ):
        return None
    return settled["unpublished_creation"]["restored"]["replaces_uid"]


async def _refuse_a_delete_over_another_claim(
    thread_id: str, metadata: Mapping[str, Any], *, container_provisioner: Any
) -> None:
    """Refuse while a claim that is not the Session's own has its name.

    No Delete takes it away: after a restore from a backup the files may be in
    it. 409, not a retryable 503: only an operator who takes that claim away
    helps. A wake that stopped because its claim was gone says from now on
    that it was replaced, as the refusal does.
    """

    owner = WorkspaceOwner.session(thread_id)
    if await container_provisioner.another_claim(owner) is None:
        return
    released = released_pod_of_a_wake(metadata.get("workspace_container") or {})
    if released is not None:
        await container_provisioner.restore_volume_is_present(owner, str(released))
    raise HTTPException(
        status_code=409,
        detail={
            "code": REASON_VOLUME_REPLACED,
            "message": (
                "The storage of this workspace was replaced. "
                "Ask an administrator before you delete it."
            ),
        },
    )


def _ends_a_refused_restore(metadata: Mapping[str, Any]) -> bool:
    """A soft End of the Session, settled or still pending, names a refused restore.

    Such an End settled the restore creation the cluster refused, without a
    Pod; the Pod it replaced (``unpublished_creation.restored``) is not yet
    retired for a permanent Delete, and no ensure pass is left to ask for
    the restore again.
    """

    for key in (
        "_stateless_claim_retirement",
        "_stateless_workspace_retirement_settled",
    ):
        marker = metadata.get(key)
        unpublished = (
            marker.get("unpublished_creation") if isinstance(marker, Mapping) else None
        )
        if isinstance(unpublished, Mapping) and "restored" in unpublished:
            return True
    return False


async def _turn_waits_for_the_start(store: Any, thread_id: str) -> bool:
    """Whether a claim holds the queue of a Session whose workspace is not Ready.
    It is given back within minutes, and the same End can go through then."""
    async with store.acquire() as conn:
        queue = await queue_state_for(conn, unit_id=thread_id)
    return queue is not None and queue["state"] == STATE_LEASED


def _workspace_still_starting() -> HTTPException:
    return HTTPException(
        status_code=503,
        detail=(
            "The workspace of this Session is still starting. "
            "Try again in a few minutes."
        ),
    )


def _restore_not_ready_for_retirement() -> HTTPException:
    """End's retryable refusal while a creation or restore is not exactly Ready."""
    return HTTPException(
        status_code=503,
        detail=(
            "Stateless workspace creation and restore must reach "
            "exact Ready authority before retirement"
        ),
    )


async def _settle_retained_startup(
    thread_id: str,
    result: Mapping[str, Any],
    *,
    dependencies: ThreadRetirementDependencies,
) -> None:
    """The last step of an End that :func:`reconcile_stateless_thread_retirement`
    left at ``retained_business_pending``."""

    container_provisioner = dependencies.container_provisioner
    owner = WorkspaceOwner.session(thread_id)
    retained = result["retained_startup_attention"]
    async with container_provisioner._workspace_mutation_guard(
        owner, scope="workspace_container"
    ) as owned:
        if (
            not owned
            or not await container_provisioner.retained_startup_attention_stop_is_exact(
                owner, retained, _mutation_guard_held=True
            )
            or not await dependencies.store.finish_stateless_thread_workspace_retirement(
                thread_id,
                expected_retained_startup_attention=retained,
                expected_terminal_token=int(result["closure"]["terminal_token"]),
            )
        ):
            raise HTTPException(
                status_code=503,
                detail="Retained startup settlement remains incomplete",
            )


async def reconcile_stateless_thread_retirement(
    thread_id: str,
    *,
    force: bool,
    permanent: bool,
    dependencies: ThreadRetirementDependencies,
    ahead_of_permanent_delete: bool = False,
    leave_another_claim: bool = False,
    abandon_uploads: bool = False,
    disposition: Literal["ended", "suspended"] = "ended",
    store_answers: Callable[[], Awaitable[bool]] | None = None,
    pod_attests: Callable[[], Awaitable[bool]] | None = None,
) -> dict[str, Any]:
    """Converge one already-serialized stateless terminal lifecycle.

    Queue closure is the first durable effect. Claimant quiescence, exact
    remote shell retirement and snapshot/delete then occur in that order.
    The retained-attention variant leaves marker clearance to the full End
    funnel after its business stand-down. Every ambiguous boundary keeps the
    ended thread + closed queue marker for the same-token retry.

    ``disposition="suspended"`` runs an idle release of a waiting Session's
    Pod (never forced, never permanent) up to the point where its processes
    are stopped: Begin answers ``busy`` with a reason instead of raising; the
    preflight drives no creation or restore; before the resident stage the
    release asks ``store_answers`` whether the snapshot store answers,
    ``pod_attests`` whether the Pod is the exact live one the marker names,
    and the Pod whether its cloud folders have files left to upload, and goes
    on only through
    :meth:`~orchestrator.database.postgres.PostgresDB.mark_stateless_thread_idle_release_process_stage`
    (a no from any of them cancels the release, which leaves the Session as
    it was; a refused cancel ends the pass without the mark). A retry past
    the mark asks none of them. After the shell stage it returns ``quiesced``
    with the marker's token, Pod UID and host key; the caller captures,
    verifies, settles and finishes. The release block and End's finish never
    run for it.

    Only a soft End a person asked for ends a woken Session whose restore
    Pod the cluster refused through that refusal, keeping its snapshot. A
    permanent Delete, and a soft End ``ahead_of_permanent_delete`` (account
    retirement's), keep asking for the restore through the ensure pass, so
    they never leave the Session ended in a shape no Delete can remove yet.

    Files written to a cloud folder that are not uploaded yet stop the
    resident stage with 409 ``cloud_uploads_pending`` and their names; a
    retry goes on once they are uploaded. ``abandon_uploads`` goes on without
    them and records which ones (:func:`_record_lost_uploads`). It is what a
    person's forced End asks for, never what ``force`` alone means: the
    system retries an End with ``force`` too, and must not drop files nobody
    gave up. A Delete that can still be refused so has only ended the Session:
    Resume and End go on from there, as after a refused End.
    """

    if disposition not in ("ended", "suspended"):
        raise ValueError("stateless retirement disposition is unknown")
    idle_release = disposition == "suspended"
    if idle_release and (
        force or permanent or store_answers is None or pod_attests is None
    ):
        raise ValueError(
            "an idle release is neither forced nor permanent, and asks the "
            "snapshot store and the Pod first"
        )
    idle_wait_seconds = container_idle_wait_seconds() if idle_release else None

    postgres_db = dependencies.store
    agent_provisioner = dependencies.agent_provisioner
    container_provisioner = dependencies.container_provisioner
    workspace_suspension_service = dependencies.workspace_suspension_service
    logger = dependencies.logger
    _build_agent_cloud_mount = dependencies.build_agent_cloud_mount
    _stateless_retirement_marker = stateless_retirement_marker

    from orchestrator.services.stateless_session_retirement import (
        CloudUploadsUnfinished,
        ShellRetirementUnavailable,
        retire_stateless_session_shell,
        retire_stateless_workspace_residents,
        verify_stateless_workspace_residents_retired,
        workspace_uploads_refusal,
    )
    from shared.session_retirement import (
        mark_session_claim_eviction_requested,
        stateless_retirement_release_authorized,
    )

    async def _rebase_stale_terminal_runtime_or_raise(
        *,
        terminal_token: int,
        retired_runtime_incarnation: str,
    ) -> None:
        """Retarget the pending fence, then require a fresh retirement pass."""

        rebased = await postgres_db.rebase_stateless_thread_workspace_retirement(
            thread_id,
            terminal_token=terminal_token,
            retired_runtime_incarnation=retired_runtime_incarnation,
            permanent=permanent,
        )
        if not rebased:
            raise HTTPException(
                status_code=503,
                detail="Terminal workspace successor authority is not yet safe",
            )
        raise HTTPException(
            status_code=503,
            detail="Terminal workspace authority advanced; retry retirement",
        )

    # A transitional/legacy Kubernetes row can lack its immutable Pod UID.
    # There is no safe absence proof for that shape: Pod creation precedes DB
    # binding/runtime publication, so even a backing-less 404 can follow a
    # crash plus force deletion while the partitioned process still runs.
    workspace_absence_proven = False
    initial_creation = None
    retained_startup_attention = None
    unpublished_creation = None
    volume_missing_for = None
    soft_end_first = False
    preflight_thread = await postgres_db.get_thread(thread_id)
    if preflight_thread is None:
        return {"state": "missing"}
    preflight_metadata = thread_metadata_object(preflight_thread)
    if permanent and not leave_another_claim:
        # Before anything is written: nothing is stopped or discarded for it.
        await _refuse_a_delete_over_another_claim(
            thread_id, preflight_metadata, container_provisioner=container_provisioner
        )
    if permanent and _ends_a_refused_restore(preflight_metadata):
        # A soft End already ended the refused restore without a Pod. The Pod
        # it replaced cannot yet be retired for a permanent Delete (its
        # terminal reclaim needs a runtime the End's marker does not name),
        # and no ensure path is left: waiting does not help, only a Resume
        # does. Refuse before Begin writes anything. With its volume gone no
        # Resume helps either: Begin then names the Pod it replaced.
        volume_missing_for = await _refused_restore_ended_without_its_volume(
            thread_id,
            preflight_metadata,
            container_provisioner=container_provisioner,
        )
        if volume_missing_for is None:
            raise HTTPException(
                status_code=409,
                detail=(
                    "This Session was ended while the cluster refused its "
                    "workspace. Resume it, and delete it once its workspace runs "
                    "again."
                ),
            )
    if permanent and _soft_end_of_a_pod_already_retired(preflight_metadata):
        soft_end_first = True
    if (
        not idle_release
        and not permanent
        and await _idle_release_is_settling(postgres_db, thread_id, preflight_metadata)
    ):
        # The release captured the Pod's files and began retiring it, but the
        # Pod is not yet proven asleep. Taking it over now would leave End
        # without the snapshot proof only the release's settle writes. Once
        # settled, the Session is asleep and End ends it from the snapshot.
        # A permanent Delete gives the snapshot up and goes on.
        raise session_workspace_lifecycle_busy()
    preflight_workspace = preflight_metadata.get("workspace_container") or {}
    preflight_binding = preflight_metadata.get("_workspace_binding") or {}
    if isinstance(preflight_workspace, dict) and isinstance(preflight_binding, dict):
        preflight_backing = str(preflight_binding.get("backing_id") or "")
        preflight_physical = bool(
            preflight_workspace.get("provisioner") == "k8s"
            or preflight_backing.startswith("k8s-")
        )
        preflight_runtime = preflight_workspace.get("_runtime_incarnation")
        settled_present = (
            "_stateless_workspace_retirement_settled" in preflight_metadata
        )
        pending_authority = preflight_metadata.get("_stateless_claim_retirement")
        pending_retains_runtime = bool(
            isinstance(pending_authority, dict)
            and pending_authority.get("runtime_incarnation")
        )
        restore_marker_present = "_snapshot_restore_required" in preflight_workspace
        restore_required = preflight_workspace.get("_snapshot_restore_required", False)
        if restore_marker_present and type(restore_required) is not bool:
            raise HTTPException(
                status_code=503,
                detail="Stateless workspace restore authority is malformed",
            )
        creation_pending = "_runtime_creation" in preflight_workspace
        restore_pending = (
            preflight_thread.get("status") != "ended" and restore_required is True
        )
        if idle_release and (creation_pending or restore_pending):
            # An idle release never drives a creation or a restore: a Session
            # whose workspace is not exactly Ready is left as it is.
            return {"state": "busy", "reason": "not_releasable"}
        if (
            restore_pending
            and not creation_pending
            and await _restore_need_not_finish_before_end(
                thread_id,
                workspace=preflight_workspace,
                binding=preflight_binding,
                pending_authority=pending_authority,
                permanent=permanent,
                container_provisioner=container_provisioner,
            )
        ):
            # An asleep Session ends from its snapshot, and a Delete gives the
            # snapshot up: neither waits for a restore into a new Pod.
            restore_pending = False
        # The durable creation marker is the only authority that may bridge a
        # committed Kubernetes create and its exact UID publication. Markerless
        # historical rows remain fail-closed.
        if (
            preflight_physical
            and not preflight_runtime
            and not settled_present
            and not pending_retains_runtime
            and not creation_pending
        ):
            raise HTTPException(
                status_code=503,
                detail=(
                    "Stateless workspace runtime identity is unavailable; "
                    "workspace reconciliation must publish an exact UID first"
                ),
            )
        if (
            isinstance(pending_authority, dict)
            and "initial_creation" in pending_authority
        ):
            initial_creation = pending_authority["initial_creation"]
        elif (
            isinstance(pending_authority, dict)
            and "retained_startup_attention" in pending_authority
        ):
            retained_startup_attention = pending_authority["retained_startup_attention"]
        elif (
            isinstance(pending_authority, dict)
            and "unpublished_creation" in pending_authority
        ):
            unpublished_creation = pending_authority["unpublished_creation"]
        elif creation_pending and not restore_pending:
            retained_source = (
                await postgres_db.get_current_retained_startup_attention_source(
                    thread_id
                )
            )
            capture_retained = getattr(
                type(container_provisioner),
                "capture_retained_stateless_startup_attention_retirement",
                None,
            )
            if retained_source is not None and not callable(capture_retained):
                raise HTTPException(503, "Retained startup capture is unavailable")
            if retained_source is not None and callable(capture_retained):
                retained_startup_attention = await capture_retained(
                    container_provisioner, WorkspaceOwner.session(thread_id)
                )
                if retained_startup_attention != retained_source:
                    raise HTTPException(
                        503, "Retained startup physical identity changed"
                    )
            capture_initial = getattr(
                type(container_provisioner),
                "capture_initial_stateless_creation_retirement",
                None,
            )
            if retained_source is None and callable(capture_initial):
                initial_creation = await capture_initial(
                    container_provisioner, WorkspaceOwner.session(thread_id)
                )
            # The cluster refused the one Pod create (a LimitRange, a quota, a
            # policy): no Pod or UID exists, so none can ever reach Ready.
            capture_unpublished = getattr(
                type(container_provisioner),
                "capture_unpublished_stateless_creation_retirement",
                None,
            )
            if (
                retained_source is None
                and initial_creation is None
                and callable(capture_unpublished)
            ):
                unpublished_creation = await capture_unpublished(
                    container_provisioner, WorkspaceOwner.session(thread_id)
                )
        elif (
            creation_pending
            and restore_pending
            and not preflight_runtime
            and not permanent
            and not ahead_of_permanent_delete
        ):
            # A woken Session whose one restore create the cluster refused: no
            # Pod or UID exists, and its files wait in the snapshot. A soft End
            # settles that creation instead of an ensure pass, which could
            # give the creation back and create a Pod inside End. A permanent
            # Delete, or an End on the way to one, keeps the ensure path: its
            # restore is asked for again until the cluster accepts the Pod.
            capture_unpublished = getattr(
                type(container_provisioner),
                "capture_unpublished_stateless_creation_retirement",
                None,
            )
            if callable(capture_unpublished):
                unpublished_creation = await capture_unpublished(
                    container_provisioner, WorkspaceOwner.session(thread_id)
                )
        if permanent and retained_startup_attention is not None:
            # Only an End retires such a start. The Delete goes on from it.
            retained_startup_attention = None
            soft_end_first = True
        if (creation_pending or restore_pending) and (
            not soft_end_first
            and initial_creation is None
            and retained_startup_attention is None
            and unpublished_creation is None
        ):
            # Cancellation after the one-shot Pod call may leave a published
            # UID but no Ready binding/fingerprint. Terminal retirement cannot
            # infer those fields or mutate the thread to ended first: doing so
            # would make exact continuation reject the lifecycle forever.
            # A restore retry has a second edge: exact UID continuation
            # publishes the restored Pod as ``restoring`` and leaves the
            # snapshot debt to a later extraction pass, which publishes Ready
            # and clears the debt together. Under the already-held distributed
            # lifecycle lock, drive one exact reconciliation pass and then
            # require *both* creation and restore authority to be clear before
            # Begin. If another pass is needed, leave thread and queue lifecycle
            # untouched and let the caller retry End.
            await ensure_session_workspace(
                thread_id,
                db=postgres_db,
                provisioner=container_provisioner,
                suspension=workspace_suspension_service,
                _workspace_lifecycle_lock_held=True,
            )
            preflight_thread = await postgres_db.get_thread(thread_id)
            if preflight_thread is None:
                return {"state": "missing"}
            _, creation_refusal = stateless_session_workspace_check(preflight_thread)
            preflight_metadata = thread_metadata_object(preflight_thread)
            preflight_workspace = preflight_metadata.get("workspace_container") or {}
            preflight_binding = preflight_metadata.get("_workspace_binding") or {}
            post_restore_present = (
                isinstance(preflight_workspace, dict)
                and "_snapshot_restore_required" in preflight_workspace
            )
            post_restore_required = (
                preflight_workspace.get("_snapshot_restore_required", False)
                if isinstance(preflight_workspace, dict)
                else None
            )
            post_restore_malformed = bool(
                post_restore_present and type(post_restore_required) is not bool
            )
            post_restore_pending = bool(
                preflight_thread.get("status") != "ended"
                and post_restore_required is True
            )
            volume_missing_for = _restore_stopped_without_its_volume(
                preflight_workspace
            )
            if volume_missing_for is not None:
                # No restore can bring this Session back, and none asked for a
                # Pod: it ends as from its sleep. A creation that a pass began
                # before the volume went is given up first.
                given_up = (
                    await container_provisioner.request_workspace_creation_cancellation(
                        WorkspaceOwner.session(thread_id),
                        target_disposition="deleted",
                        reclaim_shared_resources=False,
                        snapshot_restore_required=True,
                    )
                )
                if (
                    isinstance(given_up, dict)
                    and given_up.get("reconciliation_outcome") != "aborted"
                ):
                    # Its last call to the cluster is not over for sure yet.
                    raise _restore_not_ready_for_retirement()
                soft_end_first = permanent
            elif (
                creation_refusal is not None
                or not isinstance(preflight_workspace, dict)
                or preflight_workspace.get("status") != "ready"
                or "_runtime_creation" in preflight_workspace
                or post_restore_malformed
                or post_restore_pending
            ):
                if await _turn_waits_for_the_start(postgres_db, thread_id):
                    raise _workspace_still_starting()
                raise _restore_not_ready_for_retirement()

    # The files put aside were on it.
    volume_is_gone = volume_missing_for is not None
    if soft_end_first:
        # The released Pod was retired once, keeping its volume. A soft End
        # names it again, and the Delete goes on from that End as from any
        # other.
        ended_first = await reconcile_stateless_thread_retirement(
            thread_id,
            force=force,
            permanent=False,
            dependencies=dependencies,
            ahead_of_permanent_delete=True,
        )
        if ended_first.get("retained_startup_attention") is not None:
            await _settle_retained_startup(
                thread_id, ended_first, dependencies=dependencies
            )
        volume_missing_for = None
        preflight_metadata = thread_metadata_object(
            await postgres_db.get_thread(thread_id) or {}
        )

    refused_on_volume = refused_on_its_volume(preflight_metadata) or (
        unpublished_creation is not None and "retained" in unpublished_creation
    )

    def _uploads_may_refuse() -> bool:
        # A Delete whose person was not asked yet about files that are not
        # uploaded, and can still keep the Session then. A workspace that never
        # started has none, nor has one whose volume is gone. A Resumed Session
        # whose Pod was refused still has the volume of its earlier run.
        return (
            permanent
            and not abandon_uploads
            and not volume_is_gone
            and initial_creation is None
            and (unpublished_creation is None or refused_on_volume)
        )

    async def _begin_retirement(*, requested_force: bool) -> dict[str, Any]:
        try:
            if idle_release:
                # An idle release re-enters its own pending marker; it is
                # never forced.
                return await postgres_db.begin_stateless_thread_workspace_retirement(
                    thread_id,
                    disposition="suspended",
                    idle_wait_seconds=idle_wait_seconds,
                )
            return await postgres_db.begin_stateless_thread_workspace_retirement(
                thread_id,
                force=requested_force,
                permanent=permanent,
                workspace_absence_proven=workspace_absence_proven,
                **(
                    {"initial_creation": initial_creation}
                    if initial_creation is not None
                    else {}
                ),
                **(
                    {"retained_startup_attention": retained_startup_attention}
                    if retained_startup_attention is not None
                    else {}
                ),
                **(
                    {"unpublished_creation": unpublished_creation}
                    if unpublished_creation is not None
                    else {}
                ),
                **(
                    {"volume_missing_for": volume_missing_for}
                    if volume_missing_for is not None
                    else {}
                ),
                **({"uploads_may_refuse": True} if _uploads_may_refuse() else {}),
            )
        except CloudFilesNotUploaded as exc:
            raise cloud_uploads_pending(
                [],
                record=exc.folders,
                stopped=stopped_for_the_question,
                resumable=not refused_on_volume,
            ) from exc
        except RuntimeError as exc:
            # The answer is the same for every reason. The store's texts are
            # fixed; the few that name a row lose its id here.
            logger.warning(
                "Stateless retirement of thread %s was refused: %s",
                thread_id,
                _ROW_ID.sub("<id>", str(exc)),
            )
            if (
                initial_creation is not None
                or retained_startup_attention is not None
                or unpublished_creation is not None
            ) and await _turn_waits_for_the_start(postgres_db, thread_id):
                raise _workspace_still_starting() from exc
            raise HTTPException(
                status_code=503,
                detail="Stateless retirement authority is malformed or changed",
            ) from exc

    # A Session that runs is ended to learn what is not uploaded.
    stopped_for_the_question = (
        soft_end_first and preflight_thread.get("status") != "ended"
    )
    closure = await _begin_retirement(requested_force=force)
    stopped_for_the_question = permanent and preflight_thread.get("status") != "ended"
    state = str(closure.get("state") or "")
    if state == "missing":
        return {"state": "missing"}
    if state == "busy" and idle_release:
        return {"state": "busy", "reason": str(closure.get("reason") or "busy")}
    if state == "busy":
        raise HTTPException(
            status_code=409,
            detail={
                "code": "stateless_end_busy",
                **closure,
                **(
                    _files_of_a_busy_session(
                        preflight_metadata, resumable=not refused_on_volume
                    )
                    if permanent or ahead_of_permanent_delete
                    else {}
                ),
            },
        )
    if state in {
        "incompatible",
        "unsafe_missing_queue",
        "needs_runtime_preflight",
    }:
        raise HTTPException(
            status_code=409,
            detail={"code": "stateless_retirement_unsafe", **closure},
        )
    if state == "settled":
        if closure.get("permanent") is not permanent:
            raise HTTPException(
                status_code=503,
                detail="Settled stateless retirement intent is malformed",
            )
        if permanent:
            backing_id = closure.get("backing_id")
            runtime_incarnation = closure.get("runtime_incarnation")
            if "unpublished_creation" in closure:
                # Soft End kept the refused creation's PVC. No Pod ever ran, so
                # its exact storage goes without a stop proof. A PVC just
                # deleted can stay Terminating for a moment.
                for attempt in range(3):
                    if attempt:
                        await asyncio.sleep(2)
                    reclaimed = await container_provisioner.reclaim_unpublished_creation_storage(
                        WorkspaceOwner.session(thread_id),
                        closure["unpublished_creation"],
                    )
                    if reclaimed:
                        break
                if not reclaimed:
                    raise HTTPException(
                        status_code=503,
                        detail="Refused workspace creation storage cleanup is incomplete",
                    )
            elif (
                isinstance(backing_id, str)
                and backing_id.startswith("k8s-")
                or "initial_creation" in closure
            ):
                # Soft End already proved process zero and removed the exact
                # Pod. Permanent upgrade creates a new terminal-reclaim
                # generation: preserve authority cannot authorize PVC deletion.
                if not runtime_incarnation:
                    raise HTTPException(
                        status_code=503,
                        detail=("Settled workspace runtime authority is unavailable"),
                    )
                cleanup_intent = (
                    await container_provisioner.prepare_workspace_cleanup_intent(
                        WorkspaceOwner.session(thread_id),
                        expected_runtime_incarnation=str(runtime_incarnation),
                        target_disposition="deleted",
                        reclaim_shared_resources=True,
                    )
                )
                if (
                    not isinstance(cleanup_intent, dict)
                    or cleanup_intent.get("resources_captured_at") is None
                    or cleanup_intent.get("reclaim_shared_resources") is not True
                ):
                    raise HTTPException(
                        status_code=503,
                        detail=(
                            "Settled workspace permanent cleanup authority is incomplete"
                        ),
                    )
                cleanup = (
                    await container_provisioner.reconcile_workspace_cleanup_intent(
                        WorkspaceOwner.session(thread_id),
                        expected_runtime_incarnation=str(runtime_incarnation),
                        intent_generation=int(cleanup_intent["intent_generation"]),
                    )
                )
                if (
                    not isinstance(cleanup, WorkspaceCleanupOutcome)
                    or not cleanup.settled
                ):
                    raise HTTPException(
                        status_code=503,
                        detail="Settled workspace permanent cleanup is incomplete",
                    )
        ended = await postgres_db.get_thread(thread_id)
        result = {"state": "settled", "thread": ended, "closure": closure}
        if permanent:
            # The End named them, perhaps to nobody. This takes the volume.
            result["lost_uploads"] = _lost_uploads_of(
                thread_metadata_object(ended or {})
            )
        return result
    if state != "closed":
        raise HTTPException(
            status_code=503,
            detail="Stateless retirement could not close its queue",
        )

    def _refuse_another_intent() -> None:
        # A soft End does not take a Delete back. Begin already made a soft
        # End the Delete's, wherever it stopped, unless its workspace never
        # started or the clean-up works on its Pod right now.
        if closure.get("retry") and closure.get("permanent") is not permanent:
            if permanent:
                raise session_is_ending()
            raise HTTPException(
                status_code=409,
                detail="A different stateless retirement intent is still pending",
            )

    # Until its residents are retired, such a Delete is an End.
    if (
        not _uploads_may_refuse()
        or not closure.get("resident_cleanup_required")
        or closure.get("resident_acknowledged")
    ):
        _refuse_another_intent()

    raw_terminal_token = closure.get("terminal_token")
    if raw_terminal_token is None:
        raw_terminal_token = 0
    if type(raw_terminal_token) is not int or raw_terminal_token < 0:
        raise HTTPException(503, "Stateless retirement token is malformed")
    terminal_token = raw_terminal_token
    if retained_startup_attention is not None:
        retained = (
            await postgres_db.get_stateless_retained_startup_attention_retirement(
                thread_id
            )
        )
        if retained != retained_startup_attention or not closure.get(
            "claimant_quiesced"
        ):
            raise HTTPException(503, "Retained startup retirement authority changed")
        if not await postgres_db.get_stateless_retained_startup_attention_retirement(
            thread_id, require_settled=True
        ):
            cancelled = (
                await container_provisioner.request_workspace_creation_cancellation(
                    WorkspaceOwner.session(thread_id),
                    target_disposition="deleted",
                    reclaim_shared_resources=False,
                )
            )
            if not isinstance(cancelled, dict) or cancelled.get(
                "reconciliation_outcome"
            ) not in {"handed_off", "aborted"}:
                raise HTTPException(
                    503, "Retained startup cancellation remains incomplete"
                )
        cleanup = await container_provisioner.reconcile_workspace_cleanup_intent(
            WorkspaceOwner.session(thread_id),
            expected_runtime_incarnation=retained["runtime_incarnation"],
        )
        if not isinstance(cleanup, WorkspaceCleanupOutcome) or not cleanup.settled:
            raise HTTPException(503, "Retained startup cleanup remains incomplete")
        owner = WorkspaceOwner.session(thread_id)
        async with container_provisioner._workspace_mutation_guard(
            owner, scope="workspace_container"
        ) as owned:
            if (
                not owned
                or not await container_provisioner.retained_startup_attention_stop_is_exact(
                    owner, retained, _mutation_guard_held=True
                )
            ):
                raise HTTPException(503, "Retained startup storage or stop changed")
            if not await postgres_db.acknowledge_stateless_thread_runtime_process_zero(
                thread_id,
                terminal_token=terminal_token,
                runtime_incarnation=retained["runtime_incarnation"],
            ):
                raise HTTPException(
                    503, "Retained startup stop proof remains incomplete"
                )
            if not await container_provisioner.retained_startup_attention_stop_is_exact(
                owner, retained, _mutation_guard_held=True
            ):
                raise HTTPException(
                    503, "Retained startup storage changed before settlement"
                )
        return {
            "state": "retained_business_pending",
            "thread": await postgres_db.get_thread(thread_id),
            "closure": closure,
            "retained_startup_attention": retained,
        }
    if unpublished_creation is not None:
        # The cluster refused the only Pod create, so there is no shell,
        # resident or process to stop. Settle the creation the way a refused
        # Job's settles: its reconciliation reads the Pod by name, then removes
        # the seed and, for permanent End, the PVC. A PVC it just deleted can
        # stay Terminating for a moment, so try a few times.
        unpublished = await postgres_db.get_stateless_unpublished_creation_retirement(
            thread_id
        )
        if unpublished != unpublished_creation or not closure.get("claimant_quiesced"):
            raise HTTPException(503, "Refused workspace creation authority changed")
        for attempt in range(3):
            if await postgres_db.get_stateless_unpublished_creation_retirement(
                thread_id, require_settled=True
            ):
                break
            if attempt:
                await asyncio.sleep(2)
            await container_provisioner.request_workspace_creation_cancellation(
                WorkspaceOwner.session(thread_id),
                target_disposition="deleted",
                reclaim_shared_resources=permanent,
            )
        if not await postgres_db.get_stateless_unpublished_creation_retirement(
            thread_id, require_settled=True
        ):
            raise HTTPException(503, "Refused workspace creation is still settling")
        if (
            not permanent
            and not await postgres_db.finish_stateless_thread_workspace_retirement(
                thread_id
            )
        ):
            raise HTTPException(
                503, "Refused workspace retirement settlement remains incomplete"
            )
        ended = await postgres_db.get_thread(thread_id)
        return {
            "state": "settled",
            "thread": ended,
            "closure": closure,
            # Its earlier run left them on the volume.
            "lost_uploads": _lost_uploads_of(thread_metadata_object(ended or {})),
        }
    if initial_creation is not None:
        # No Ready binding ever existed. The captured initial creation may skip
        # SSH and snapshots, but shell/resident ACKs still require actual stop.
        initial = await postgres_db.get_stateless_initial_creation_retirement(thread_id)
        if initial != initial_creation or not closure.get("claimant_quiesced"):
            raise HTTPException(503, "Initial workspace retirement authority changed")
        cleanup = await container_provisioner.reconcile_workspace_cleanup_intent(
            WorkspaceOwner.session(thread_id),
            expected_runtime_incarnation=initial["runtime_incarnation"],
        )
        if not isinstance(cleanup, WorkspaceCleanupOutcome) or not cleanup.settled:
            raise HTTPException(503, "Initial workspace cleanup remains incomplete")
        if not await postgres_db.get_stateless_initial_creation_retirement(
            thread_id,
            require_settled=True,
        ) or not await postgres_db.acknowledge_stateless_thread_runtime_process_zero(
            thread_id,
            terminal_token=terminal_token,
            runtime_incarnation=initial["runtime_incarnation"],
        ):
            raise HTTPException(503, "Initial workspace stop proof remains incomplete")
        if (
            not permanent
            and not await postgres_db.finish_stateless_thread_workspace_retirement(
                thread_id
            )
        ):
            raise HTTPException(
                503, "Initial workspace retirement settlement remains incomplete"
            )
        return {
            "state": "settled",
            "thread": await postgres_db.get_thread(thread_id),
            "closure": closure,
        }

    deadline = time.monotonic() + float(
        os.environ.get("STATELESS_TERMINAL_CLAIM_ACK_TIMEOUT_S", "25")
    )
    while not closure.get("claimant_quiesced"):
        raw_losses = closure.get("claim_losses") or []
        if not isinstance(raw_losses, list) or not raw_losses or terminal_token <= 0:
            raise HTTPException(
                status_code=503,
                detail="Terminal claimant-loss authority is incomplete",
            )
        for raw_loss in raw_losses:
            if not isinstance(raw_loss, dict):
                raise HTTPException(
                    status_code=503,
                    detail="Terminal claimant-loss authority is malformed",
                )
            pod_name = str(raw_loss.get("pod") or "")
            pod_uid = str(raw_loss.get("pod_uid") or "")
            previous_token = int(raw_loss.get("lease_token") or 0)
            if not pod_name or not pod_uid or previous_token <= 0:
                raise HTTPException(
                    status_code=503,
                    detail="Terminal claimant identity is incomplete",
                )
            authority = await agent_provisioner.agent_pod_authority(
                pod_name,
                expected_pod_uid=pod_uid,
            )
            if authority == "exact_terminal":
                await postgres_db.acknowledge_stateless_thread_claimant_absent(
                    thread_id,
                    terminal_token=terminal_token,
                    previous_lease_token=previous_token,
                    previous_leased_by=pod_name,
                    previous_pod_uid=pod_uid,
                )
            elif authority == "exact_live":
                if await mark_session_claim_eviction_requested(
                    postgres_db,
                    thread_id=thread_id,
                    previous_lease_token=previous_token,
                    leased_by=pod_name,
                    pod_uid=pod_uid,
                ):
                    await agent_provisioner.delete_agent_pod_exact(
                        pod_name,
                        expected_pod_uid=pod_uid,
                    )
        closure = await _begin_retirement(requested_force=True)
        if closure.get("claimant_quiesced"):
            break
        if time.monotonic() >= deadline:
            raise HTTPException(
                status_code=503,
                detail="Terminal claimant quiescence is not yet acknowledged",
            )
        await asyncio.sleep(0.25)

    if idle_release:
        # The release's point of no return. Every path to the process stages
        # passes the mark, which also revokes the Session's execution leases;
        # its acknowledgements require it. Until it is set, a store that does
        # not answer cancels the release and the Pod serves on.
        from shared.session_retirement import stateless_retirement_authority

        current = await postgres_db.get_thread(thread_id)
        try:
            pending = (
                stateless_retirement_authority(thread_metadata_object(current))
                if current is not None
                else None
            )
        except RuntimeError:
            pending = None
        if not (
            current is not None
            and current.get("status") == "suspended"
            and pending is not None
            and pending.get("disposition") == "suspended"
            and pending.get("terminal_token") == terminal_token
        ):
            return {"state": "cancelled", "reason": idle_release_stop_reason(current)}
        if pending.get("process_stage_started") is not True:
            # Before the mark: the snapshot store must answer, the Pod must be
            # the exact live one the marker names, and its cloud folders must
            # have uploaded their files. Otherwise the release gives itself
            # back; a refused cancel (End or Delete took the release over)
            # ends the pass too. Neither reaches the mark.
            current_metadata = thread_metadata_object(current)
            pod_is_dead = False

            async def cloud_mount(thread=current):
                return await _build_agent_cloud_mount(
                    thread,
                    mount_rows=await postgres_db.list_thread_mounts(thread_id),
                    metadata=thread_metadata_object(thread),
                    terminal_retirement_token=terminal_token,
                )

            if not await store_answers():
                give_back = "store_unreachable"
            elif not await pod_attests():
                give_back = "pod_not_live"
            else:
                # A Session on a volume sleeps also after its Pod died. That
                # Pod cannot answer, and it uploads nothing any more.
                binding = current_metadata.get("_workspace_binding") or {}
                pod_is_dead = (
                    volume_uid_from_backing(binding.get("backing_id")) is not None
                    and await container_provisioner.workspace_pod_authority(
                        WorkspaceOwner.session(thread_id),
                        expected_runtime_incarnation=pending["runtime_incarnation"],
                    )
                    == "exact_terminal"
                )
                # A write may still follow this answer: the strict check of
                # the resident stage stays.
                give_back = (
                    None
                    if pod_is_dead
                    else await workspace_uploads_refusal(
                        current, terminal_token=terminal_token, cloud_mount=cloud_mount
                    )
                )
            if give_back is not None:
                if await postgres_db.cancel_stateless_thread_idle_release(
                    thread_id, terminal_token=terminal_token, reason=give_back
                ):
                    return {"state": "cancelled", "reason": give_back}
                return {
                    "state": "cancelled",
                    "reason": idle_release_stop_reason(
                        await postgres_db.get_thread(thread_id)
                    ),
                }
            if not await postgres_db.mark_stateless_thread_idle_release_process_stage(
                thread_id, terminal_token=terminal_token
            ):
                return {
                    "state": "cancelled",
                    "reason": idle_release_stop_reason(
                        await postgres_db.get_thread(thread_id)
                    ),
                }
            # A client in the workspace keeps such files in the home folder, on
            # the volume. The caches of the Pod's own sidecars went with it.
            if pod_is_dead and any(
                mount.get("access") != "read_only"
                for mount in (recorded_sidecar_plan(current_metadata) or {}).get(
                    "mounts"
                )
                or ()
            ):
                logger.warning(
                    "Session %s falls asleep after its workspace stopped by "
                    "itself: files of its cloud folder that were not uploaded "
                    "yet may be lost",
                    thread_id,
                )

    terminal_cloud_mount_cfg: dict[str, Any] | None = None
    if closure.get("resident_cleanup_required") and not closure.get(
        "resident_acknowledged"
    ):
        current = await postgres_db.get_thread(thread_id)
        if current is None:
            return {"state": "missing"}
        metadata = thread_metadata_object(current)
        workspace = metadata.get("workspace_container") or {}
        marker = _stateless_retirement_marker(current)
        runtime_incarnation = marker.get("runtime_incarnation")
        if not runtime_incarnation:
            raise HTTPException(
                status_code=503,
                detail="Resident cleanup runtime identity is unavailable",
            )
        runtime_authority = await container_provisioner.workspace_pod_authority(
            WorkspaceOwner.session(thread_id),
            expected_runtime_incarnation=str(runtime_incarnation),
        )
        if runtime_authority == "exact_terminal":
            # Exact UID plus all containers observed terminated proves both
            # shell and resident processes stopped. API-object absence alone
            # is not proof: a partitioned kubelet may keep the old process
            # running after a force deletion removes the object.
            acknowledged = await postgres_db.acknowledge_stateless_thread_shell_absent(
                thread_id,
                terminal_token=terminal_token,
                runtime_incarnation=str(runtime_incarnation),
            )
            if not acknowledged:
                raise HTTPException(
                    status_code=503,
                    detail="Absent resident retirement proof was not durable",
                )
        elif runtime_authority == "exact_live" and workspace.get("status") in {
            "ready",
            "retiring_process_zero",
        }:
            terminal_cloud_mount_cfg = await _build_agent_cloud_mount(
                current,
                mount_rows=await postgres_db.list_thread_mounts(thread_id),
                metadata=metadata,
                terminal_retirement_token=terminal_token,
            )
            try:
                proof = await retire_stateless_workspace_residents(
                    current,
                    terminal_token=terminal_token,
                    cloud_mount_cfg=terminal_cloud_mount_cfg,
                    abandon_uploads=abandon_uploads,
                    # A Delete gives them up with the home folder, once a
                    # folder that still uploads cannot refuse it any more.
                    put_aside=not abandon_uploads
                    or not (permanent or ahead_of_permanent_delete),
                )
            except ShellRetirementUnavailable as exc:
                lost_so_far = await _record_lost_uploads(
                    postgres_db, thread_id, metadata, exc, logger=logger
                )
                if isinstance(exc, CloudUploadsUnfinished):
                    logger.info(
                        "End of thread %s waits for uploads of %d cloud folder(s)",
                        thread_id,
                        len(exc.folders),
                    )
                    raise cloud_uploads_pending(
                        exc.folders,
                        record=lost_so_far if permanent else None,
                        stopped=stopped_for_the_question,
                    ) from exc
                cause = exc.__cause__
                logger.warning(
                    "Stateless terminal cleanup remains pending: thread=%s "
                    "stage=resident workspace_status=%s cloud_mount=%s cause=%s",
                    thread_id,
                    workspace.get("status"),
                    terminal_cloud_mount_cfg is not None,
                    (
                        f"{type(cause).__name__}: {str(cause)[:300]}"
                        if cause is not None
                        else type(exc).__name__
                    ),
                )
                raise HTTPException(
                    status_code=503,
                    detail="Workspace resident retirement is not yet acknowledged",
                ) from exc
            await _record_lost_uploads(
                postgres_db,
                thread_id,
                metadata,
                proof,
                uploaded=proof.uploaded_folders,
                logger=logger,
            )
            # The resident protocol's final command independently proves the
            # exact workspace has no managed-repository credential agents.
            # Persist that existing generic process-zero authority before the
            # resident ACK. Otherwise release_workspace() must repeat the SSH
            # retirement after the terminal shell record has been written and
            # can remain fail-closed forever even though this exact proof was
            # already obtained.
            process_zero_recorded = (
                await postgres_db.record_managed_repository_workspace_process_zero(
                    thread_id,
                    owner_kind="thread",
                    scope="workspace_container",
                    provisioner="k8s",
                    runtime_incarnation=proof.authority.runtime_incarnation,
                )
            )
            if not process_zero_recorded:
                raise HTTPException(
                    status_code=503,
                    detail="Managed repository process-zero proof was not durable",
                )
            acknowledged = (
                await postgres_db.acknowledge_stateless_thread_resident_retirement(
                    thread_id,
                    terminal_token=terminal_token,
                    workspace_generation=proof.authority.workspace_generation,
                    endpoint_generation=proof.authority.workspace_generation,
                    runtime_incarnation=proof.authority.runtime_incarnation,
                    host_key_fingerprint=proof.authority.host_key_fingerprint,
                    proof=proof.as_dict(),
                )
            )
            if not acknowledged:
                raise HTTPException(
                    status_code=503,
                    detail="Workspace resident retirement acknowledgement was ambiguous",
                )
        elif runtime_authority == "exact_absent" and (
            await postgres_db.acknowledge_stateless_thread_runtime_process_zero(
                thread_id,
                terminal_token=terminal_token,
                runtime_incarnation=str(runtime_incarnation),
            )
        ):
            # The Pod left before these proofs, but only after its finalizer
            # release durably recorded the exact UID's container termination.
            # That receipt, required inside the acknowledging UPDATE, is the
            # evidence exact_terminal shows; bare absence still refuses below.
            pass
        else:
            raise HTTPException(
                status_code=503,
                detail="Workspace resident runtime authority changed or is ambiguous",
            )
        closure = await _begin_retirement(requested_force=True)
        _refuse_another_intent()

    if closure.get("shell_retirement_required") and not closure.get(
        "remote_acknowledged"
    ):
        current = await postgres_db.get_thread(thread_id)
        if current is None:
            return {"state": "missing"}
        metadata = thread_metadata_object(current)
        workspace = metadata.get("workspace_container") or {}
        marker = _stateless_retirement_marker(current)
        runtime_incarnation = marker.get("runtime_incarnation")
        if not runtime_incarnation:
            raise HTTPException(
                status_code=503,
                detail="Remote shell runtime identity is unavailable",
            )
        runtime_authority = await container_provisioner.workspace_pod_authority(
            WorkspaceOwner.session(thread_id),
            expected_runtime_incarnation=str(runtime_incarnation),
        )
        if runtime_authority == "exact_live" and workspace.get("status") in {
            "ready",
            "retiring_process_zero",
        }:
            if (
                closure.get("resident_cleanup_required")
                and terminal_cloud_mount_cfg is None
            ):
                terminal_cloud_mount_cfg = await _build_agent_cloud_mount(
                    current,
                    mount_rows=await postgres_db.list_thread_mounts(thread_id),
                    metadata=metadata,
                    terminal_retirement_token=terminal_token,
                )
            try:
                authority = await retire_stateless_session_shell(
                    current,
                    terminal_token=terminal_token,
                )
                if closure.get("resident_cleanup_required"):
                    # Shell kill is a second mutation boundary. Re-scan under
                    # the exact retired-T marker so a pane/background process
                    # cannot repopulate the snapshot after the pre-kill proof.
                    await verify_stateless_workspace_residents_retired(
                        current,
                        terminal_token=terminal_token,
                        cloud_mount_cfg=terminal_cloud_mount_cfg,
                    )
            except ShellRetirementUnavailable as exc:
                cause = exc.__cause__
                logger.warning(
                    "Stateless terminal cleanup remains pending: thread=%s "
                    "stage=shell_or_postcheck workspace_status=%s "
                    "cloud_mount=%s cause=%s",
                    thread_id,
                    workspace.get("status"),
                    terminal_cloud_mount_cfg is not None,
                    (
                        f"{type(cause).__name__}: {str(cause)[:300]}"
                        if cause is not None
                        else type(exc).__name__
                    ),
                )
                raise HTTPException(
                    status_code=503,
                    detail="Remote shell retirement is not yet acknowledged",
                ) from exc
            acknowledged = (
                await postgres_db.acknowledge_stateless_thread_shell_retirement(
                    thread_id,
                    terminal_token=terminal_token,
                    workspace_generation=authority.workspace_generation,
                    endpoint_generation=authority.workspace_generation,
                    runtime_incarnation=authority.runtime_incarnation,
                    host_key_fingerprint=authority.host_key_fingerprint,
                )
            )
        elif runtime_authority == "exact_terminal":
            acknowledged = await postgres_db.acknowledge_stateless_thread_shell_absent(
                thread_id,
                terminal_token=terminal_token,
                runtime_incarnation=str(runtime_incarnation),
            )
        elif runtime_authority == "exact_absent":
            # Same exact-receipt rule as the resident stage above.
            acknowledged = (
                await postgres_db.acknowledge_stateless_thread_runtime_process_zero(
                    thread_id,
                    terminal_token=terminal_token,
                    runtime_incarnation=str(runtime_incarnation),
                )
            )
        else:
            acknowledged = False
        if not acknowledged:
            raise HTTPException(
                status_code=503,
                detail="Remote shell retirement acknowledgement was ambiguous",
            )

    # The remote effects above and workspace destruction below are separate
    # authority boundaries.  Re-lock/re-read the terminal row before *any*
    # snapshot, Pod, Service, or PVC effect and require exact claimant,
    # resident, and shell proofs.  The shared parser also rejects malformed
    # JSON booleans/ACK tuples and post-ACK incarnation drift.
    closure = await _begin_retirement(requested_force=True)
    if str(closure.get("state") or "") != "closed":
        raise HTTPException(
            status_code=503,
            detail="Stateless retirement authority changed before workspace release",
        )

    current = await postgres_db.get_thread(thread_id)
    if current is None:
        return {"state": "missing"}
    metadata = thread_metadata_object(current)
    try:
        release_authority = stateless_retirement_release_authorized(metadata)
    except RuntimeError as exc:
        raise HTTPException(
            status_code=503,
            detail="Stateless retirement proofs are incomplete or malformed",
        ) from exc
    if int(release_authority["terminal_token"]) != terminal_token:
        raise HTTPException(
            status_code=503,
            detail="Stateless retirement token changed before workspace release",
        )
    if idle_release:
        # The processes are stopped and acknowledged. The release service
        # captures, verifies and settles the Pod itself, then finishes.
        return {
            "state": "quiesced",
            "terminal_token": terminal_token,
            "runtime_incarnation": release_authority.get("runtime_incarnation"),
            "host_key_fingerprint": release_authority.get("host_key_fingerprint"),
        }
    workspace = metadata.get("workspace_container") or {}
    marker = _stateless_retirement_marker(current)
    binding = metadata.get("_workspace_binding") or {}
    backing_id = str(binding.get("backing_id") or "")
    runtime_incarnation = marker.get("runtime_incarnation")
    runtime_authority = "not_applicable"
    if workspace.get("provisioner") == "k8s" and runtime_incarnation:
        runtime_authority = await container_provisioner.workspace_pod_authority(
            WorkspaceOwner.session(thread_id),
            expected_runtime_incarnation=str(runtime_incarnation),
        )
    physical_workspace = bool(
        workspace.get("provisioner") == "k8s"
        or backing_id.startswith("k8s-")
        or runtime_incarnation
    )
    if physical_workspace and not (
        backing_id.startswith("k8s-pod:") or backing_id.startswith("k8s-pvc:")
    ):
        raise HTTPException(
            status_code=503,
            detail="Stateless workspace backing authority is incomplete",
        )
    requires_snapshot = bool(not permanent and backing_id.startswith("k8s-pod:"))
    raw_snapshot_proof = workspace.get("_snapshot_restore_required", False)
    if type(raw_snapshot_proof) is not bool:
        raise HTTPException(
            status_code=503,
            detail="Stateless snapshot proof is malformed",
        )
    snapshot_already_captured = raw_snapshot_proof is True

    def _terminal_snapshot_generation() -> str:
        """The name under which this End stores its snapshot, and finds it."""
        ended_at = current.get("ended_at")
        runtime = str(runtime_incarnation)
        fingerprint = str(marker.get("host_key_fingerprint") or "")
        workspace_generation = release_authority.get("workspace_generation")
        namespace = workspace.get("namespace")
        try:
            thread_uuid = UUID(thread_id)
            runtime_uuid = UUID(runtime)
            generation_uuid = UUID(workspace_generation)
        except (TypeError, ValueError, AttributeError) as exc:
            raise HTTPException(
                status_code=503,
                detail="Required snapshot identity is malformed",
            ) from exc
        if (
            str(thread_uuid) != thread_id
            or str(runtime_uuid) != runtime
            or str(generation_uuid) != workspace_generation
            or type(closure.get("terminal_token")) is not int
            or terminal_token <= 0
            or current.get("status") != "ended"
            or not isinstance(ended_at, datetime)
            or ended_at.tzinfo is None
            or ended_at.utcoffset() is None
            or not fingerprint.startswith("SHA256:")
            or len(fingerprint) > 128
            or any(char.isspace() for char in fingerprint)
            or not isinstance(namespace, str)
            or not namespace
            or ":" in namespace
            or backing_id != f"k8s-pod:{namespace}:{runtime}"
        ):
            raise HTTPException(
                status_code=503,
                detail="Required snapshot identity is malformed",
            )
        return session_end_snapshot_name(
            thread_uuid, terminal_token=terminal_token, runtime_incarnation=runtime
        )

    async def _snapshot_ack() -> bool:
        return await postgres_db.mark_stateless_thread_snapshot_restore_required(
            thread_id,
            terminal_token=terminal_token,
            expected_runtime_incarnation=str(runtime_incarnation),
            expected_host_key_fingerprint=marker.get("host_key_fingerprint"),
            expected_workspace_generation=release_authority.get("workspace_generation"),
            expected_backing_id=backing_id,
        )

    async def _record_stored_snapshot() -> None:
        """The Pod can give no snapshot any more. An End that was cut off may
        have stored one: record it. Only a store that has none proves a loss."""
        if workspace.get("_runtime_incarnation") != runtime_incarnation:
            # The clean-up has settled this Pod: nothing can be recorded.
            raise SessionFilesLost()
        generation = _terminal_snapshot_generation()
        try:
            stored, answer = await asyncio.wait_for(
                dependencies.snapshot_service.reconcile_terminal_snapshot_generation(
                    thread_id,
                    terminal_generation=generation,
                    entity_type="threads",
                    expected_runtime_incarnation=str(runtime_incarnation),
                    expected_host_key_fingerprint=marker.get("host_key_fingerprint"),
                ),
                timeout=snapshot_limit_seconds("STATELESS_TERMINAL_RELEASE_TIMEOUT_S"),
            )
        except asyncio.TimeoutError:
            stored, answer = False, "timed out"
        if stored is not True:
            if answer == "missing":
                raise SessionFilesLost()
            logger.warning(
                "The snapshot of thread %s could not be looked up in the store: %s",
                thread_id,
                answer,
            )
            raise HTTPException(
                status_code=503,
                detail="Required emptyDir snapshot could not be looked up in the store",
            )
        if not await _snapshot_ack():
            raise HTTPException(
                status_code=503,
                detail="Stateless snapshot proof could not be recorded",
            )

    if runtime_authority in {"replacement", "unknown"}:
        raise HTTPException(
            status_code=503,
            detail="Stateless workspace runtime authority changed or is ambiguous",
        )
    if runtime_authority == "exact_absent":
        if requires_snapshot and not snapshot_already_captured:
            await _record_stored_snapshot()
        if permanent:
            cleanup_intent = (
                await container_provisioner.prepare_workspace_cleanup_intent(
                    WorkspaceOwner.session(thread_id),
                    expected_runtime_incarnation=str(runtime_incarnation),
                    target_disposition="deleted",
                    reclaim_shared_resources=True,
                )
            )
            if (
                not isinstance(cleanup_intent, dict)
                or cleanup_intent.get("resources_captured_at") is None
                or cleanup_intent.get("reclaim_shared_resources") is not True
            ):
                raise HTTPException(
                    status_code=503,
                    detail="Stateless absent workspace cleanup authority is incomplete",
                )
            cleanup = await container_provisioner.reconcile_workspace_cleanup_intent(
                WorkspaceOwner.session(thread_id),
                expected_runtime_incarnation=str(runtime_incarnation),
                intent_generation=int(cleanup_intent["intent_generation"]),
            )
            released = isinstance(cleanup, WorkspaceCleanupOutcome) and cleanup.settled
        else:
            released = await container_provisioner.release_absent_workspace(
                WorkspaceOwner.session(thread_id),
                reclaim_volume=False,
                expected_runtime_incarnation=str(runtime_incarnation),
                strict=True,
            )
        if not released:
            raise HTTPException(
                status_code=503,
                detail="Stateless absent workspace cleanup remains incomplete",
            )
    elif physical_workspace:
        if not runtime_incarnation:
            raise HTTPException(
                status_code=503,
                detail="Stateless workspace runtime identity is unavailable",
            )
        if runtime_authority == "exact_terminal":
            if requires_snapshot and not snapshot_already_captured:
                # An emptyDir whose runtime is already terminal cannot be
                # archived now. Do not clear retirement authority without the
                # proof of a snapshot; without one the clean-up has the object.
                await _record_stored_snapshot()
            # Persist disposition and exact captured resource identities before
            # any Kubernetes effect. Permanent End cannot reuse preserve-only
            # authority to reclaim PVC/Service state.
            cleanup_intent = (
                await container_provisioner.prepare_workspace_cleanup_intent(
                    WorkspaceOwner.session(thread_id),
                    expected_runtime_incarnation=str(runtime_incarnation),
                    target_disposition="deleted",
                    reclaim_shared_resources=permanent,
                )
            )
            if (
                not isinstance(cleanup_intent, dict)
                or cleanup_intent.get("resources_captured_at") is None
                or bool(cleanup_intent.get("reclaim_shared_resources")) is not permanent
            ):
                raise HTTPException(
                    status_code=503,
                    detail="Terminal workspace cleanup authority is incomplete",
                )
            deletion = await container_provisioner.delete_workspace_with_outcome(
                WorkspaceOwner.session(thread_id),
                expected_runtime_incarnation=str(runtime_incarnation),
                wait_for_exact_absence=True,
                target_disposition="deleted",
                reclaim_shared_resources=permanent,
                cleanup_intent=cleanup_intent,
            )
            if deletion.stale_target_settled:
                await _rebase_stale_terminal_runtime_or_raise(
                    terminal_token=terminal_token,
                    retired_runtime_incarnation=str(runtime_incarnation),
                )
            if not deletion.current_deleted:
                raise HTTPException(
                    status_code=503,
                    detail="Terminal workspace Pod deletion remains incomplete",
                )
            cleanup = await container_provisioner.reconcile_workspace_cleanup_intent(
                WorkspaceOwner.session(thread_id),
                expected_runtime_incarnation=str(runtime_incarnation),
                intent_generation=int(cleanup_intent["intent_generation"]),
            )
            if not isinstance(cleanup, WorkspaceCleanupOutcome) or not cleanup.settled:
                raise HTTPException(
                    status_code=503,
                    detail="Terminal workspace cleanup remains incomplete",
                )
        elif runtime_authority != "exact_live":
            raise HTTPException(
                status_code=503,
                detail="Stateless workspace runtime identity is unavailable",
            )
        else:
            expected_runtime = str(runtime_incarnation)
            expected_fingerprint = (
                str(marker.get("host_key_fingerprint"))
                if marker.get("host_key_fingerprint")
                else None
            )
            terminal_snapshot_generation = None
            terminal_snapshot_created_at = None
            if requires_snapshot and not snapshot_already_captured:
                terminal_snapshot_generation = _terminal_snapshot_generation()
                terminal_snapshot_created_at = current["ended_at"].isoformat()

            # Capture the exact physical identity before the archive. For a
            # required emptyDir snapshot, release_workspace claims the cleanup
            # intent only after the durable capture ACK; PVC and already-proven
            # paths keep their existing early intent capture.
            try:
                teardown_identity = (
                    await container_provisioner.capture_terminal_workspace_identity(
                        WorkspaceOwner.session(thread_id)
                    )
                )
            except WorkspaceRuntimeAuthorityError as exc:
                raise HTTPException(
                    status_code=503,
                    detail="Live workspace teardown identity is unavailable",
                ) from exc
            if (
                teardown_identity.pod_uid != expected_runtime
                or not teardown_identity.pod_ip
                or teardown_identity.ssh_host_key_fingerprint != expected_fingerprint
            ):
                raise HTTPException(
                    status_code=503,
                    detail="Live workspace teardown identity changed",
                )
            if not (requires_snapshot and not snapshot_already_captured):
                cleanup_intent = (
                    await container_provisioner.prepare_workspace_cleanup_intent(
                        WorkspaceOwner.session(thread_id),
                        expected_runtime_incarnation=expected_runtime,
                        target_disposition="deleted",
                        reclaim_shared_resources=permanent,
                        identity=teardown_identity,
                    )
                )
                if (
                    not isinstance(cleanup_intent, dict)
                    or cleanup_intent.get("resources_captured_at") is None
                    or bool(cleanup_intent.get("reclaim_shared_resources"))
                    is not permanent
                ):
                    raise HTTPException(
                        status_code=503,
                        detail="Live workspace cleanup authority is incomplete",
                    )

            try:
                released = await asyncio.wait_for(
                    container_provisioner.release_workspace(
                        WorkspaceOwner.session(thread_id),
                        reclaim_volume=permanent,
                        require_snapshot=(
                            requires_snapshot and not snapshot_already_captured
                        ),
                        expected_runtime_incarnation=expected_runtime,
                        expected_host_key_fingerprint=expected_fingerprint,
                        on_snapshot_captured=(
                            _snapshot_ack
                            if requires_snapshot and not snapshot_already_captured
                            else None
                        ),
                        capture_snapshot=(
                            requires_snapshot and not snapshot_already_captured
                        ),
                        strict_terminal_snapshot=True,
                        terminal_snapshot_generation=terminal_snapshot_generation,
                        terminal_snapshot_created_at=terminal_snapshot_created_at,
                        strict=True,
                        teardown_identity=teardown_identity,
                    ),
                    timeout=snapshot_limit_seconds(
                        "STATELESS_TERMINAL_RELEASE_TIMEOUT_S"
                    ),
                )
            except asyncio.TimeoutError as exc:
                raise HTTPException(
                    status_code=503,
                    detail="Stateless workspace retirement timed out",
                ) from exc
            if not released:
                raise HTTPException(
                    status_code=503,
                    detail="Stateless workspace retirement remains incomplete",
                )
    elif workspace.get("provisioner") == "k8s":
        # Missing context is not proof that the deterministic pod name is free.
        # A never-provisioned sandbox may finish only after Kubernetes confirms
        # no physical runtime exists; ambiguity keeps the marker retryable.
        released = await container_provisioner.release_absent_workspace(
            WorkspaceOwner.session(thread_id),
            reclaim_volume=permanent,
            strict=True,
        )
        if not released:
            raise HTTPException(
                status_code=503,
                detail="Stateless workspace absence could not be established",
            )

    if (
        not permanent
        and not await postgres_db.finish_stateless_thread_workspace_retirement(
            thread_id
        )
    ):
        raise HTTPException(
            status_code=503,
            detail="Stateless workspace retirement proofs did not settle",
        )
    return {
        "state": "settled",
        "thread": current,
        "closure": closure,
        "lost_uploads": _lost_uploads_of(metadata),
    }


SESSION_END_WORKSPACE_HANDOFF_TIMEOUT_S = 30.0


async def delete_main_cloud_session_folder(
    thread: dict[str, Any], *, main_cloud_router: Any, logger: logging.Logger
) -> None:
    """Delete a permanently ended session's main-cloud folder, best effort.

    The folder lives on the installation that created it. When this replica
    cannot resolve that installation (the cloud was not answering at startup
    and its authority is not established yet), the delete answers a typed
    503 before the thread row goes, so End stays retryable instead of a 500
    that leaves the folder behind. A failed remote delete only logs.
    """
    session_handle_str = thread.get("main_cloud_session_handle") or thread.get(
        "nc_session_folder"
    )
    if not session_handle_str:
        return
    try:
        backend = main_cloud_router.for_thread(thread)
    except FeatureNotAvailable as exc:
        raise HTTPException(
            status_code=503,
            detail={
                "code": "main_cloud_unavailable",
                "message": (
                    "This session's cloud folder is on a cloud installation "
                    "that is not reachable yet; retry the delete."
                ),
            },
        ) from exc
    if not backend.is_initialized:
        return
    try:
        session_handle = SessionFolderHandle.from_db(
            session_handle_str, backend=backend.backend_id
        )
        await backend.delete_session_folder(session_handle)
    except Exception as exc:
        logger.warning(
            "Failed to delete main-cloud session folder for thread %s: %s",
            thread.get("id"),
            exc,
        )


@asynccontextmanager
async def _end_workspace_ownership(store, thread_id: str, *, lane: str, held: bool):
    if held:
        yield True
    elif lane == "pinned":
        async with store.try_thread_advisory_lock(thread_id) as owned:
            yield owned
    else:
        async with store.stateless_session_workspace_ensure_lock(
            thread_id, wait=True
        ) as owned:
            yield owned


async def end_thread_flow(
    thread_id: str,
    thread: dict[str, Any],
    *,
    permanent: bool,
    force: bool,
    officer_retire_reason: str = "retired",
    officer_post_required: bool = False,
    include_officer_handoff: bool = False,
    expected_runtime_generation: str | None = None,
    expected_stateless_retirement_token: int | None = None,
    expected_stateless_retirement_runtime: str | None = None,
    expected_agent_id: str | None = None,
    expected_attach_token: str | None = None,
    require_expected_agent_offline: bool = False,
    retirement_cause: Literal["runtime_lost"] | None = None,
    settle_status: Literal["ended", "suspended"] = "ended",
    local_runtime_quiesced: bool = False,
    retiring_agent_response_pending: bool = False,
    require_physical_agent_stop: bool = False,
    ahead_of_permanent_delete: bool = False,
    leave_another_claim: bool = False,
    abandon_uploads: bool = False,
    by_a_person: bool = False,
    dependencies: ThreadRetirementDependencies,
) -> dict[str, Any]:
    """Join an active Session creator before admitting a fresh physical End.

    ``ahead_of_permanent_delete`` marks a soft End a permanent Delete will
    follow (account retirement): it never ends a refused restore through the
    refusal. ``abandon_uploads`` is a person's forced End: it goes on without
    the cloud uploads that do not finish and names them (both: see
    :func:`reconcile_stateless_thread_retirement`). Without it, a Delete that
    has not begun is refused while the home folder has files of a cloud folder
    that were not uploaded.
    ``leave_another_claim`` is for a Delete whose refusal nobody would read
    (account retirement, the detector's retry of one that has begun): a volume
    claim that has the Session's name but is not its own does not stop it. The
    claim stays either way.
    ``by_a_person`` is for the End that its owner asks for, now or once more while it
    is open (:func:`session_vm_final_save.how_it_may_stop`).
    """
    options = dict(
        permanent=permanent,
        force=force,
        officer_retire_reason=officer_retire_reason,
        officer_post_required=officer_post_required,
        include_officer_handoff=include_officer_handoff,
        expected_runtime_generation=expected_runtime_generation,
        expected_stateless_retirement_token=expected_stateless_retirement_token,
        expected_stateless_retirement_runtime=expected_stateless_retirement_runtime,
        expected_agent_id=expected_agent_id,
        expected_attach_token=expected_attach_token,
        require_expected_agent_offline=require_expected_agent_offline,
        retirement_cause=retirement_cause,
        settle_status=settle_status,
        local_runtime_quiesced=local_runtime_quiesced,
        retiring_agent_response_pending=retiring_agent_response_pending,
        require_physical_agent_stop=require_physical_agent_stop,
        ahead_of_permanent_delete=ahead_of_permanent_delete,
        leave_another_claim=leave_another_claim,
        abandon_uploads=abandon_uploads,
        by_a_person=by_a_person,
        dependencies=dependencies,
    )
    store = dependencies.store
    lane = thread.get("execution_lane")

    async def end(row: dict[str, Any], **more: Any) -> dict[str, Any]:
        answer = await _end_thread_flow_owned(thread_id, row, **options, **more)
        if (
            lane == "stateless"
            or settle_status != "ended"
            or answer.get("status") not in {"ended", "deleted"}
        ):
            return answer
        # A stateless End looks itself. Here the agent said at its last attach
        # what the home folder has.
        lost = _lost_uploads_of(thread_metadata_object(row))
        return {**answer, **_names_lost_uploads(lost, permanent=permanent)}

    workspace = thread_metadata_object(thread).get("workspace_container")
    physical_workspace = (
        isinstance(workspace, Mapping) and workspace.get("provisioner") == "k8s"
    )
    signal = getattr(type(store), "session_workspace_observation_yield_request", None)
    already_authorized = (
        lane == "pinned"
        and thread.get("runtime_retirement_token") is not None
        and thread.get("runtime_retirement_authorized_at") is not None
    )
    if (
        not callable(signal)
        or lane not in {"pinned", "stateless"}
        or (
            declared_thread_workspace_backend(thread) != "sandbox"
            and not physical_workspace
        )
        or already_authorized
    ):
        return await end(thread)
    try:
        generation = str(UUID(str(thread.get("runtime_generation") or "")))
    except ValueError as exc:
        raise HTTPException(409, "Thread runtime generation unavailable") from exc
    if (
        expected_runtime_generation is not None
        and generation != expected_runtime_generation
    ):
        raise HTTPException(409, "Thread runtime generation changed")

    captured_actor = (thread.get("agent_id"), thread.get("runtime_attach_token"))
    deadline = (
        asyncio.get_running_loop().time() + SESSION_END_WORKSPACE_HANDOFF_TIMEOUT_S
    )
    admission_started = False
    try:
        async with AsyncExitStack() as ownership:
            async with signal(
                store,
                thread_id,
                runtime_generation=generation,
                wait_timeout_s=SESSION_END_WORKSPACE_HANDOFF_TIMEOUT_S,
            ):
                remaining = max(0.0, deadline - asyncio.get_running_loop().time())
                lock = (
                    store.thread_advisory_lock(thread_id, wait_timeout_s=remaining)
                    if lane == "pinned"
                    else store.stateless_session_workspace_ensure_lock(
                        thread_id, wait=True, wait_timeout_s=remaining
                    )
                )
                # Include the existing lock helper's connection/command wait
                # in this request's deadline, not just its contention polling.
                async with asyncio.timeout(remaining):
                    if not await ownership.enter_async_context(lock):
                        raise TimeoutError("workspace lifecycle ownership unavailable")
            # The creator has joined its writes/probes and yielded every
            # borrowed lock. Drop the scheduling signal before End's own
            # guarded continuation; only the real lock authorizes Begin.
            fresh = await store.get_thread(thread_id)
            if fresh is None:
                return {"status": "deleted"}
            if (
                str(fresh.get("runtime_generation") or "") != generation
                or fresh.get("execution_lane") != lane
                or (
                    fresh.get("status") != "ended"
                    and (fresh.get("agent_id"), fresh.get("runtime_attach_token"))
                    != captured_actor
                )
            ):
                raise HTTPException(
                    409, "Thread runtime identity changed while waiting for End"
                )
            admission_started = True
            return await end(fresh, _workspace_lock_held=True)
    except TimeoutError as exc:
        if admission_started:
            # A cleanup timeout after durable Begin is not a rejected End.
            raise
        raise session_workspace_lifecycle_busy() from exc


def _end_is_open(thread: Mapping[str, Any] | None) -> bool:
    """An End has begun and is not done. A Delete cannot take its place."""
    thread = thread or {}
    context = thread.get("runtime_retirement_context") or {}
    if isinstance(context, str):
        context = json.loads(context)
    return (
        thread.get("runtime_retirement_token") is not None
        and not thread.get("runtime_retirement_permanent")
        and context.get("settle_status") == "ended"
    )


def _end_was_left_in_its_sleep(thread: Mapping[str, Any] | None) -> bool:
    """Before SRW could finish the End of a sleeping Session, it stayed open."""
    return (thread or {}).get("status") == "suspended" and _end_is_open(thread)


def _was_resumed() -> HTTPException:
    return HTTPException(
        status_code=409,
        detail={
            "code": "session_was_resumed",
            "message": "The session was not deleted: it was resumed in the "
            "meantime. Delete it again if it should still go.",
        },
    )


def _is_of_this_life(thread: Mapping[str, Any], life: str) -> None:
    """A Delete is for the Session as it was when the Delete began. A Resume makes a
    new life. An End of that one still saves its files, and nobody has deleted it."""
    if str(thread.get("runtime_generation")) != life:
        raise _was_resumed()


async def _delete_comes_after_its_end(store: Any, thread_id: str, life: str) -> bool:
    """That End is authorized, so it is finished first. From now on it saves nothing,
    and the detector goes on with both. False: there is no such End, or it has no files
    to give up."""
    thread = await store.get_thread(thread_id)
    if (
        thread is None
        or not _end_is_open(thread)
        or thread.get("runtime_retirement_authorized_at") is None
    ):
        return False
    _is_of_this_life(thread, life)
    return await give_the_files_up(
        store, thread, str(thread["runtime_retirement_token"]), then_delete=True
    )


async def _end_thread_flow_owned(
    thread_id: str,
    thread: dict[str, Any],
    *,
    permanent: bool,
    force: bool,
    officer_retire_reason: str = "retired",
    officer_post_required: bool = False,
    include_officer_handoff: bool = False,
    expected_runtime_generation: str | None = None,
    expected_stateless_retirement_token: int | None = None,
    expected_stateless_retirement_runtime: str | None = None,
    expected_agent_id: str | None = None,
    expected_attach_token: str | None = None,
    require_expected_agent_offline: bool = False,
    retirement_cause: Literal["runtime_lost"] | None = None,
    settle_status: Literal["ended", "suspended"] = "ended",
    local_runtime_quiesced: bool = False,
    retiring_agent_response_pending: bool = False,
    require_physical_agent_stop: bool = False,
    ahead_of_permanent_delete: bool = False,
    leave_another_claim: bool = False,
    abandon_uploads: bool = False,
    by_a_person: bool = False,
    only_this_life: str | None = None,
    dependencies: ThreadRetirementDependencies,
    _workspace_lock_held: bool = False,
) -> dict[str, Any]:
    """The End funnel body — everything ``end_thread`` does after auth.

    Shared by the owner-facing DELETE and the project-admin officer
    decommission endpoint (officer_post.md §5): both must run the same
    stand-down, resource release, and status write, so there is exactly one
    way a thread leaves service. ``officer_retire_reason`` is recorded on
    the post's incarnation entry when the thread holds one ('retired' for a
    direct DELETE, 'decommissioned' via the endpoint). Direct End permits the
    transaction's orphan-only branch; the explicit project endpoint requires
    that its expected thread still holds the post. ``include_officer_handoff``
    is an internal response bridge for that endpoint, never a public request
    field. ``only_this_life`` is the generation that a Delete, or an End that goes
    before it, is for. Unlike ``expected_runtime_generation`` it says nothing about
    the agent, which an End takes away.
    """

    postgres_db = dependencies.store
    container_provisioner = dependencies.container_provisioner
    vm_provisioner = dependencies.vm_provisioner
    snapshot_service = dependencies.snapshot_service
    gitea_client = dependencies.gitea_client
    main_cloud_router = dependencies.main_cloud_router
    logger = dependencies.logger
    pinned = dependencies.pinned_retirement
    _agent_pod_provision_intent_zero_candidate = (
        pinned.agent_pod_provision_intent_zero_candidate
    )
    _begin_pinned_thread_retirement = pinned.begin_pinned_thread_retirement
    _cleanup_pinned_thread_retirement = pinned.cleanup_pinned_thread_retirement
    _complete_retiring_soft_warm_binding_release = (
        pinned.complete_retiring_soft_warm_binding_release
    )
    _pinned_retirement_is_current = pinned.pinned_retirement_is_current
    _pre_registration_agent_pod_zero_candidate = (
        pinned.pre_registration_agent_pod_zero_candidate
    )
    _recover_agent_pod_provision_intent_zero = (
        pinned.recover_agent_pod_provision_intent_zero
    )
    _recover_pre_registration_agent_pod_zero = (
        pinned.recover_pre_registration_agent_pod_zero
    )
    _retirement_context_runtime_exposed = pinned.retirement_context_runtime_exposed
    _retirement_has_exact_local_quiescence = (
        pinned.retirement_has_exact_local_quiescence
    )
    _revoke_never_delivered_protected_reader = (
        pinned.revoke_never_delivered_protected_reader
    )
    _fence_never_published_protected_workspace = (
        pinned.fence_never_published_protected_workspace
    )
    _reconcile_stateless_thread_retirement = partial(
        reconcile_stateless_thread_retirement, dependencies=dependencies
    )
    _thread_turn_in_flight = partial(thread_turn_in_flight, dependencies=dependencies)
    _require_stateless_end_workspace = dependencies.require_stateless_end_workspace
    _decommission_officer_post = dependencies.decommission_officer_post
    _conclude_conference_if_any = dependencies.conclude_conference_if_any

    def _retirement_stage_event_from_receipt(
        retirement: Mapping[str, Any],
        current_thread: Mapping[str, Any],
        row: Mapping[str, Any] | None,
    ) -> tuple[bool, dict[str, Any] | None]:
        return retirement_stage_event_from_receipt(
            retirement,
            current_thread,
            row,
            never_delivered_protected_reader_shape=(
                pinned.never_delivered_protected_reader_shape
            ),
        )

    if permanent and settle_status != "ended":
        raise ValueError("permanent retirement cannot settle suspended")
    if require_physical_agent_stop and (
        permanent or settle_status != "suspended" or retiring_agent_response_pending
    ):
        raise ValueError("idle physical stop requires an orchestrator soft retirement")
    if retiring_agent_response_pending and not local_runtime_quiesced:
        raise ValueError("retiring agent response requires local quiescence")
    stateless = thread.get("execution_lane") == "stateless"
    initial_status = thread.get("status")
    initial_stateless_authority: dict[str, Any] | None = None
    # A Delete that has begun already knows which disk it takes.
    asks_for_the_disk = (
        permanent
        and not stateless
        and not (
            thread.get("runtime_retirement_permanent") is True
            and thread.get("runtime_retirement_authorized_at") is not None
        )
    )

    if asks_for_the_disk and not leave_another_claim:
        # Before anything is written: nothing is stopped or discarded for it.
        await refuse_over_a_found_disk(
            thread_id, store=postgres_db, vm_provisioner=vm_provisioner
        )
    if thread_metadata_object(thread).get("vm") and (
        asks_for_the_disk
        or not (permanent or stateless)
        and settle_status == "ended"
        and thread.get("runtime_retirement_token") is None
    ):
        # Before anything is written, too.
        await wait_for_the_vm_of_a_wake(
            thread_id, store=postgres_db, deleting=permanent
        )

    async def _a_turn_runs() -> bool:
        return bool(
            expected_runtime_generation is None
            and not (
                thread.get("runtime_retirement_token") is not None
                and thread.get("runtime_retirement_authorized_at") is not None
            )
            and await _thread_turn_in_flight(thread)
            and not await _exact_stopped_pinned_agent_for_normal_end(
                thread, dependencies=dependencies
            )
        )

    if asks_for_the_disk and not force and not abandon_uploads:
        # They are on that disk. The answer to this question stops a turn, too.
        not_uploaded = _lost_uploads_of(thread_metadata_object(thread))
        if not_uploaded:
            if await _a_turn_runs():
                raise _turn_in_flight(thread_metadata_object(thread))
            jobs = await _officer_jobs_in_flight(thread, store=postgres_db)
            if jobs:
                return _officer_jobs_and_files(jobs, thread_metadata_object(thread))
            raise cloud_uploads_pending([], record=not_uploaded)
    if permanent and not stateless:
        life = expected_runtime_generation or str(thread.get("runtime_generation"))
        if expected_runtime_generation is None and (
            thread.get("status") == "ended" or _end_is_open(thread)
        ):
            # Only a Resume makes a new life of that one. A sleep that comes to its end
            # makes one too, so a Delete that met a sleep is not bound to it.
            only_this_life = life
        held = await postgres_db.get_thread(thread_id)
        token = held_end(held)
        if token or held is not None and only_this_life is not None:
            _is_of_this_life(held, life)
        if token and await give_the_files_up(
            postgres_db, held, token, then_delete=True
        ):
            # What an End or a sleep has begun cannot become a Delete. So that is
            # finished first, without a save. The detector goes on with both.
            ended: dict[str, Any] = {}
            try:
                ended = await _end_thread_flow_owned(
                    thread_id,
                    held,
                    permanent=False,
                    force=True,
                    settle_status=str(held_as(held)),
                    only_this_life=life,
                    dependencies=dependencies,
                    _workspace_lock_held=_workspace_lock_held,
                )
            except HTTPException as exc:
                if exc.status_code != 503:
                    raise
            if ended.get("status") != held_as(held):
                return {
                    "status": "ending",
                    "retirement_disposition": "ended",
                    "retirement_permanent": True,
                }
            thread = await postgres_db.get_thread(thread_id)
            if thread is None:
                return {"status": "deleted"}
            initial_status = thread.get("status")
            # The Delete is for that Session. A Resume has made another one.
            accepted = await accepted_deletes(postgres_db, thread_id)
            if not accepted:
                now = await postgres_db.get_thread(thread_id)
                if now is None:
                    return {"status": "deleted"}
                if not now.get("runtime_retirement_permanent"):
                    raise _was_resumed()
                # The detector, or another click, has begun the Delete meanwhile.
                return {
                    "status": "ending",
                    "retirement_disposition": "ended",
                    "retirement_permanent": True,
                }
            expected_runtime_generation = accepted[0]["expected_runtime_generation"]
            expected_agent_id = accepted[0]["expected_agent_id"]
            expected_attach_token = accepted[0]["expected_attach_token"]
    if (
        (by_a_person or ahead_of_permanent_delete)
        and settle_status == "ended"
        and not stateless
    ):
        held = await postgres_db.get_thread(thread_id)
        if held_as(held) == "suspended":
            # A sleep that is held at its VM comes first. Whoever asks for the End is
            # told what it waits for, and may let that VM go as at an End.
            asleep = await _end_thread_flow_owned(
                thread_id,
                held,
                permanent=False,
                force=True,
                settle_status="suspended",
                ahead_of_permanent_delete=ahead_of_permanent_delete,
                by_a_person=by_a_person,
                dependencies=dependencies,
                _workspace_lock_held=_workspace_lock_held,
            )
            if asleep.get("status") != "suspended":
                return asleep
            thread = await postgres_db.get_thread(thread_id) or thread
            initial_status = thread.get("status")
    if (
        not permanent
        and not stateless
        and (
            ahead_of_permanent_delete
            # A person's. One that the server or the agent begins has stopped the
            # runtime already: it is held at its VM (``save_before_the_end``).
            or expected_runtime_generation is None
            and thread.get("runtime_retirement_token") is None
        )
    ):
        await wait_for_the_vm_of_a_found_disk(
            thread_id,
            store=postgres_db,
            vm_provisioner=vm_provisioner,
            ending=not ahead_of_permanent_delete,
        )
    if not stateless and permanent:
        life = expected_runtime_generation or str(thread.get("runtime_generation"))
        goes_on_later = {
            "status": "ending",
            "retirement_disposition": "ended",
            "retirement_permanent": True,
        }
        terminal_join = await postgres_db.reserve_pinned_thread_idle_terminal_end(
            thread_id,
        )
        ends_first = terminal_join == "vm_is_starting"
        if ends_first:
            await wait_for_the_vm_of_a_wake(thread_id, store=postgres_db, deleting=True)
        elif terminal_join == "held":
            ends_first = _end_was_left_in_its_sleep(
                await postgres_db.get_thread(thread_id)
            )
        if ends_first:
            # The next VM runs and is not ready, or an End was begun and left. The End
            # goes first: it stops the VM and keeps the disk, which this Delete takes.
            try:
                await _end_thread_flow_owned(
                    thread_id,
                    await postgres_db.get_thread(thread_id) or thread,
                    permanent=False,
                    force=True,
                    only_this_life=life,
                    dependencies=dependencies,
                    _workspace_lock_held=_workspace_lock_held,
                )
            except HTTPException:
                # It waits for a save, for example, that this Delete makes needless.
                if not await _delete_comes_after_its_end(postgres_db, thread_id, life):
                    raise
                return goes_on_later
            thread = await postgres_db.get_thread(thread_id)
            if thread is None:
                return {"status": "deleted"}
            _is_of_this_life(thread, life)
            if thread.get("status") == "ended":
                # A Resume from here on makes a Session that nobody deleted.
                initial_status = "ended"
                expected_runtime_generation = str(thread["runtime_generation"])
                expected_agent_id = str(thread.get("agent_id") or "")
                expected_attach_token = str(thread.get("runtime_attach_token") or "")
                terminal_join = (
                    await postgres_db.reserve_pinned_thread_idle_terminal_end(thread_id)
                )
            else:
                terminal_join = "held"
        if terminal_join == "waiting_for_release":
            return goes_on_later
        if terminal_join in {"wake_won", "held"}:
            # Somebody else can be at that End just now, such as the detector.
            if await _delete_comes_after_its_end(postgres_db, thread_id, life):
                return goes_on_later
            raise HTTPException(
                status_code=409,
                detail={"code": "pinned_idle_terminal_join_held"},
            )
        if terminal_join == "missing":
            return {"status": "deleted"}

    async def _stand_down(
        authoritative_thread: dict[str, Any],
        *,
        retirement_authority: Mapping[str, Any] | None = None,
        converge_authorized: bool = False,
    ) -> dict[str, Any] | None:
        """Run idempotent End-owned stand-down under durable authority.

        For the first linked Officer transition, ``retirement_authority`` is
        appended in the same database transaction as decommission after the
        transaction's in-flight refusal point. Every other caller authorizes
        before entering this helper. ``converge_authorized`` makes a retry of
        an irrevocable retirement ignore a newly observed Officer-job warning
        rather than returning a force prompt for work that is already ending.
        """

        authoritative_metadata = thread_metadata_object(authoritative_thread)
        officer_meta = (authoritative_metadata.get("config_override") or {}).get(
            "officer"
        ) or {}
        handoff: dict[str, Any] | None = None
        if isinstance(officer_meta, dict) and officer_meta.get("enabled") in (
            True,
            "true",
            "True",
            1,
        ):
            try:
                handoff = await _decommission_officer_post(
                    authoritative_thread,
                    reason=officer_retire_reason,
                    force=force or converge_authorized,
                    allow_orphan_retirement=not officer_post_required,
                    retirement=retirement_authority,
                )
            except OfficerPostLifecycleConflict as exc:
                raise HTTPException(status_code=409, detail=exc.detail) from exc
            # An enabled legacy/orphan thread may own no durable post. It must
            # still be disabled before ordinary End continues, but it may not
            # harvest over another incarnation. Current-post failures are NOT
            # swallowed: the authoritative method raises and End stays
            # visibly retryable.
            if handoff and handoff.get("blocked_by_in_flight"):
                return handoff
            if not handoff:
                disabled = await postgres_db.merge_thread_config_override(
                    thread_id, {"officer": {"enabled": False}}
                )
                if not disabled:
                    raise RuntimeError(
                        f"Officer stand-down could not disable thread {thread_id}"
                    )
        await _conclude_conference_if_any(authoritative_thread)
        return handoff

    async def _delete_auxiliary_state(
        authoritative_thread: dict[str, Any],
    ) -> None:
        """Best-effort external records removed only for permanent End."""

        authoritative_metadata = thread_metadata_object(authoritative_thread)
        authoritative_ws = authoritative_metadata.get("workspace_container") or {}
        if snapshot_service.is_available:
            try:
                fresh = await postgres_db.get_thread(thread_id) or {}
                for key in thread_metadata_object(fresh).get("log_archive_keys") or []:
                    await snapshot_service.delete_blob(str(key))
            except Exception as exc:
                logger.warning(
                    "Log archive cleanup failed for deleted thread %s: %s",
                    thread_id,
                    exc,
                )

        repo_name = authoritative_ws.get("repo_name")
        if repo_name:
            if not await revoke_and_delete_managed_repository(
                postgres_db, gitea_client, repo_name
            ):
                raise RuntimeError("Repository credential revocation is retryable")

        await delete_main_cloud_session_folder(
            authoritative_thread, main_cloud_router=main_cloud_router, logger=logger
        )

        # The session's citations, annotations, tags and source links, and any
        # source nothing else uses (citation engine overhaul WP5). Its
        # memories stay: they belong to the project. Best-effort like the log
        # archives: rows of a deleted thread are unreachable through the API.
        vector_db = dependencies.vector_db
        if vector_db is not None:
            try:
                async with vector_db.acquire() as conn:
                    await conn.execute(
                        "SELECT retire_session_citations($1::uuid)", thread_id
                    )
            except Exception as exc:
                logger.warning(
                    "Citation cleanup failed for deleted thread %s: %s",
                    thread_id,
                    exc,
                )

    if not stateless:
        if not force and await _a_turn_runs():
            # Fast observational no-op for the common non-force refusal.  The
            # locked post-Begin probe below still catches a turn admitted in
            # the narrow interval before the token closes durable admission.
            raise _turn_in_flight()
        if expected_runtime_generation is not None:
            pre_begin = await postgres_db.get_thread(thread_id)
            identity_mismatch = bool(
                pre_begin is None
                or str(pre_begin.get("runtime_generation") or "")
                != expected_runtime_generation
                or str(pre_begin.get("agent_id") or "") != str(expected_agent_id or "")
                or str(pre_begin.get("runtime_attach_token") or "")
                != str(expected_attach_token or "")
            )
            if (
                not identity_mismatch
                and pre_begin is not None
                and pre_begin.get("runtime_retirement_token") is not None
            ):
                pending_context = pre_begin.get("runtime_retirement_context") or {}
                if isinstance(pending_context, str):
                    try:
                        pending_context = json.loads(pending_context)
                    except (TypeError, ValueError):
                        pending_context = {}
                identity_mismatch = bool(
                    not isinstance(pending_context, Mapping)
                    or str(pending_context.get("generation") or "")
                    != expected_runtime_generation
                    or str(pending_context.get("agent_id") or "")
                    != str(expected_agent_id or "")
                    or str(pending_context.get("runtime_attach_token") or "")
                    != str(expected_attach_token or "")
                    or bool(pre_begin.get("runtime_retirement_permanent"))
                    != bool(permanent)
                    or str(pending_context.get("settle_status") or "") != settle_status
                )
            if identity_mismatch:
                if permanent and pre_begin is not None:
                    _is_of_this_life(pre_begin, expected_runtime_generation)
                raise HTTPException(
                    status_code=409,
                    detail={"code": "pinned_runtime_identity_mismatch"},
                )
        begin_identity: dict[str, Any] = {}
        if expected_runtime_generation is not None:
            begin_identity = {
                "expected_runtime_generation": expected_runtime_generation,
                "expected_agent_id": expected_agent_id,
                "expected_attach_token": expected_attach_token,
                "require_agent_offline": require_expected_agent_offline,
            }
        elif only_this_life is not None:
            begin_identity = {"expected_runtime_generation": only_this_life}
        # Only an orchestrator that lost the runtime names a cause. It is
        # written once into the immutable context; a person's End writes none
        # and a later End reusing a pending token inherits the first Begin's.
        if retirement_cause is not None:
            begin_identity["cause"] = retirement_cause
        # A legacy create can leave a failed VM marker with no source that
        # Begin could retire. Prove that generation empty and drop the marker
        # first; until then End refuses rather than strand the agent Pod.
        legacy_vm_thread = await postgres_db.get_thread(thread_id)
        looked_at: Mapping[str, Any] | None = None
        if isinstance(legacy_vm_thread, Mapping):
            absence = await settle_legacy_failed_vm_absence(
                legacy_vm_thread,
                store=postgres_db,
                vm_provisioner=vm_provisioner,
                logger=logger,
            )
            if absence in ("pending", "held"):
                raise HTTPException(
                    status_code=409,
                    detail={
                        "code": "pinned_retirement_conflict",
                        "reason": "legacy_vm_absence_pending",
                        "message": (
                            VM_TAKES_DISK_ALONG_MESSAGE
                            if absence == "held"
                            else (
                                "SRW is still making sure that the failed VM of this "
                                "session is gone. End the session again in a few "
                                "minutes."
                            )
                        ),
                    },
                )
            if asks_for_the_disk:
                # That proof keeps a disk that it finds, and a VM that was still being
                # made is on record now.
                looked_at = await (
                    leave_a_found_disk
                    if leave_another_claim
                    else refuse_over_a_found_disk
                )(thread_id, store=postgres_db, vm_provisioner=vm_provisioner)
        retirement = await _begin_pinned_thread_retirement(
            thread_id,
            permanent=permanent,
            settle_status=settle_status,
            **begin_identity,
        )
        state = str(retirement.get("state") or "")
        if state == "missing":
            return {"status": "deleted"}
        if state == "settled" and not permanent:
            return {"status": settle_status}
        if retirement.get("reason") == "session_vm_is_starting":
            await wait_for_the_vm_of_a_wake(thread_id, store=postgres_db)
        if retirement.get("reason") == "generation_changed" and (
            permanent or only_this_life is not None
        ):
            raise _was_resumed()
        if state != "pending":
            raise HTTPException(
                status_code=409,
                detail={
                    "code": "pinned_retirement_conflict",
                    "reason": retirement.get("reason") or state,
                    **(
                        {
                            "message": "Close active IDE or SSH access, then retry ending this session"
                        }
                        if retirement.get("reason") == "active_workspace_access"
                        else {
                            "message": "The session is still ending. Delete it again in a minute."
                        }
                        if permanent
                        and retirement.get("reason") == "retirement_mode_changed"
                        else {}
                    ),
                },
            )
        # Idle admission installs this row atomically with the same pinned
        # retirement token. A watchdog, owner retry or another replica must
        # recover the physical-Pod-stop requirement from durable authority,
        # never from the initiating caller's in-memory option.
        idle_stop = await postgres_db.fetchrow(
            "SELECT id FROM vm_idle_operations WHERE owner_kind='thread' "
            "AND owner_id=$1::uuid AND release_kind='pinned_thread' "
            "AND thread_runtime_generation=$2::uuid "
            "AND thread_retirement_token=$3::uuid AND closed_at IS NULL",
            thread_id,
            retirement["generation"],
            retirement["token"],
        )
        if require_physical_agent_stop and idle_stop is None:
            raise HTTPException(
                status_code=409,
                detail={"code": "pinned_idle_retirement_source_changed"},
            )
        require_physical_agent_stop = idle_stop is not None
        already_authorized = retirement.get("authorized_at") is not None
        if by_a_person and thread_metadata_object(thread).get("vm"):
            # Before the lock: the detector may be at work on this End just now.
            await a_person_ends_it(postgres_db, thread_id, str(retirement["token"]))

        async def _abort_hidden_preflight() -> str:
            """Resolve this request's pre-authorization marker exactly.

            ``aborted`` is the only outcome that permits a refusal to be
            reported as an observational no-op. A concurrent authorization is
            irrevocable and must converge as ``ending``; an exact hidden
            marker that somehow survives two CAS attempts is left for the
            bounded stale-preflight reaper and reported as recovery-required.
            """

            token = str(retirement["token"])
            generation = str(retirement["generation"])
            if await postgres_db.abort_pinned_thread_retirement(
                thread_id, token=token, generation=generation
            ):
                return "aborted"
            current = await postgres_db.get_thread(thread_id)
            if current is None:
                return "superseded"
            if (
                str(current.get("runtime_generation") or "") != generation
                or str(current.get("runtime_retirement_token") or "") != token
            ):
                return "superseded"
            if current.get("runtime_retirement_authorized_at") is not None:
                return "authorized"
            if await postgres_db.abort_pinned_thread_retirement(
                thread_id, token=token, generation=generation
            ):
                return "aborted"
            current = await postgres_db.get_thread(thread_id)
            if (
                current is None
                or str(current.get("runtime_generation") or "") != generation
                or str(current.get("runtime_retirement_token") or "") != token
            ):
                return "superseded"
            if current.get("runtime_retirement_authorized_at") is not None:
                return "authorized"
            return "preflight"

        def _ending_response(
            *,
            retry_after_ms: int | None = None,
            retiring_agent_exit_authorized: bool = False,
        ) -> dict[str, Any]:
            response: dict[str, Any] = {
                "status": "ending",
                "retirement_disposition": settle_status,
                "retirement_permanent": bool(permanent),
            }
            if retry_after_ms is not None:
                response["retry_after_ms"] = retry_after_ms
            if retiring_agent_exit_authorized:
                response["retiring_agent_exit_authorized"] = True
                response["session_runtime_retirement_token"] = str(retirement["token"])
            return response

        if (
            looked_at is not None
            and not already_authorized
            and not is_what_was_looked_at(looked_at, retirement.get("context"))
        ):
            # Nobody has asked whose the disk of this VM is.
            if await _abort_hidden_preflight() == "authorized":
                return _ending_response(retry_after_ms=250)
            raise vm_changed_meanwhile(thread_id)

        if expected_runtime_generation is not None:
            captured = retirement.get("context") or {}
            identity_matches = bool(
                str(retirement.get("generation") or "") == expected_runtime_generation
                and str(captured.get("agent_id") or "") == str(expected_agent_id or "")
                and str(captured.get("runtime_attach_token") or "")
                == str(expected_attach_token or "")
            )
            if not identity_matches:
                if not retirement.get("reused") and not already_authorized:
                    abort_outcome = await _abort_hidden_preflight()
                    if abort_outcome == "authorized":
                        return _ending_response(retry_after_ms=250)
                raise HTTPException(
                    status_code=409,
                    detail={"code": "pinned_runtime_identity_mismatch"},
                )

        # The protected-engage producer and every pinned workspace ensure use
        # this same cross-replica lock. Fresh physical End already owns it;
        # an admitted retry must still obtain it before further cleanup.
        async with _end_workspace_ownership(
            postgres_db, thread_id, lane="pinned", held=_workspace_lock_held
        ) as lock_owner:
            if not lock_owner:
                if already_authorized:
                    return _ending_response(retry_after_ms=250)
                abort_outcome = await _abort_hidden_preflight()
                if abort_outcome == "authorized":
                    return _ending_response(retry_after_ms=250)
                raise HTTPException(
                    status_code=503,
                    detail={
                        "code": (
                            "pinned_retirement_preflight_busy"
                            if abort_outcome in {"aborted", "superseded"}
                            else "pinned_retirement_preflight_recovery_required"
                        ),
                        "message": (
                            "Runtime lifecycle work is still converging; retry End."
                        ),
                    },
                )
            if not await _pinned_retirement_is_current(retirement):
                raise HTTPException(
                    status_code=409, detail="Pinned retirement authority changed"
                )
            context = retirement.get("context")
            context = {} if context is None else context
            captured_agent = (
                context.get("agent") if isinstance(context, Mapping) else None
            )
            probe_thread = {
                "id": thread_id,
                "runtime_generation": retirement.get("generation"),
                "runtime_retirement_token": retirement.get("token"),
                "runtime_retirement_context": context,
                "agent_id": (captured_agent or {}).get("id")
                if isinstance(captured_agent, Mapping)
                else None,
            }
            if (
                not already_authorized
                and not force
                and await _thread_turn_in_flight(probe_thread)
                and not await _exact_stopped_pinned_agent_for_normal_end(
                    probe_thread, dependencies=dependencies
                )
            ):
                abort_outcome = await _abort_hidden_preflight()
                if abort_outcome == "authorized":
                    return _ending_response(retry_after_ms=250)
                if abort_outcome == "preflight":
                    raise HTTPException(
                        status_code=503,
                        detail={
                            "code": "pinned_retirement_preflight_recovery_required"
                        },
                    )
                raise _turn_in_flight()

            authoritative_thread = await postgres_db.get_thread(thread_id)
            if authoritative_thread is None:
                return {"status": "deleted"}
            officer_handoff = None
            authoritative_metadata = thread_metadata_object(authoritative_thread)
            officer_cfg = (authoritative_metadata.get("config_override") or {}).get(
                "officer"
            ) or {}
            linked_officer_authorization = bool(
                not already_authorized
                and settle_status == "ended"
                and isinstance(officer_cfg, Mapping)
                and officer_cfg.get("enabled") in (True, "true", "True", 1)
                and authoritative_thread.get("project_id") is not None
            )

            # A linked Officer's no-force in-flight decision and its durable
            # post mutation share one transaction with authorization. Every
            # other runtime authorizes before any stand-down/conference
            # mutation. Thus an unauthorized marker remains safe for the
            # stale-preflight reaper to clear after a crashed request.
            if linked_officer_authorization:
                try:
                    officer_handoff = await _stand_down(
                        authoritative_thread,
                        retirement_authority=retirement,
                    )
                except BaseException:
                    abort_outcome = await asyncio.shield(_abort_hidden_preflight())
                    if abort_outcome == "authorized":
                        return _ending_response(retry_after_ms=250)
                    raise
                if officer_handoff and officer_handoff.get("blocked_by_in_flight"):
                    abort_outcome = await _abort_hidden_preflight()
                    if abort_outcome == "authorized":
                        return _ending_response(retry_after_ms=250)
                    if abort_outcome == "preflight":
                        raise HTTPException(
                            status_code=503,
                            detail={
                                "code": "pinned_retirement_preflight_recovery_required"
                            },
                        )
                    return officer_post_lifecycle_service.officer_in_flight_decommission_response(
                        officer_handoff
                    )
                already_authorized = True
                retirement["authorized_at"] = True
            elif not already_authorized:
                if not await postgres_db.authorize_pinned_thread_retirement(
                    thread_id,
                    token=str(retirement["token"]),
                    generation=str(retirement["generation"]),
                    settle_status=settle_status,
                ):
                    raise HTTPException(
                        status_code=409,
                        detail={"code": "pinned_retirement_authorization_refused"},
                    )
                retirement["authorized_at"] = True
                already_authorized = True

            # Authorization is append-only. Retries must replay these
            # idempotent obligations instead of skipping them after a crash.
            if settle_status == "ended" and not linked_officer_authorization:
                await _stand_down(
                    authoritative_thread,
                    converge_authorized=already_authorized,
                )
            authoritative_thread = (
                await postgres_db.get_thread(thread_id) or authoritative_thread
            )
            if ahead_of_permanent_delete:
                # The account goes, so nobody comes back for the files of a VM that is
                # still there, and nobody could answer a hold.
                await give_the_files_up(
                    postgres_db,
                    authoritative_thread,
                    str(retirement["token"]),
                    then_delete=False,
                )

            runtime_exposed = _retirement_context_runtime_exposed(retirement)
            local_quiescence = _retirement_has_exact_local_quiescence(
                retirement, authoritative_thread
            )
            if (
                runtime_exposed
                and not local_quiescence
                and _agent_pod_provision_intent_zero_candidate(
                    retirement, authoritative_thread
                )
            ):
                # The provision intent predates the Pod create effect and no
                # session owner ever bound. Observe/delete only its exact
                # attempt-labelled name, then receipt the durable absence.
                recovered_provision_intent = (
                    await _recover_agent_pod_provision_intent_zero(
                        retirement, authoritative_thread
                    )
                )
                if recovered_provision_intent:
                    authoritative_thread = (
                        await postgres_db.get_thread(thread_id) or authoritative_thread
                    )
                    local_quiescence = _retirement_has_exact_local_quiescence(
                        retirement, authoritative_thread
                    )
            if (
                runtime_exposed
                and not local_quiescence
                and _pre_registration_agent_pod_zero_candidate(
                    retirement, authoritative_thread
                )
            ):
                # Begin closed registration before this lifecycle lock was
                # acquired. A complete pre-registration Pod has no session
                # identity that can ACK, so End owns its exact UID stop and
                # atomically clears only that captured marker with the proof.
                recovered_pre_registration = (
                    await _recover_pre_registration_agent_pod_zero(
                        retirement, authoritative_thread
                    )
                )
                if recovered_pre_registration:
                    authoritative_thread = (
                        await postgres_db.get_thread(thread_id) or authoritative_thread
                    )
                    local_quiescence = _retirement_has_exact_local_quiescence(
                        retirement, authoritative_thread
                    )
            prior_soft_settlement = False
            if permanent and runtime_exposed and not local_quiescence:
                prior_soft_settlement = (
                    await postgres_db.pinned_thread_has_prior_soft_settlement(
                        thread_id,
                        runtime_generation=str(retirement["generation"]),
                        retirement_token=str(retirement["token"]),
                    )
                )
            raw_local_quiescence = authoritative_thread.get(
                "runtime_retirement_local_quiescence"
            )
            if isinstance(raw_local_quiescence, str):
                try:
                    raw_local_quiescence = json.loads(raw_local_quiescence)
                except (TypeError, ValueError):
                    raw_local_quiescence = None
            agent_local_quiescence = bool(
                local_quiescence
                and isinstance(raw_local_quiescence, Mapping)
                and raw_local_quiescence.get("quiescence_actor") == "agent"
            )
            context = retirement.get("context")
            context = {} if context is None else context
            captured_agent = (
                context.get("agent") if isinstance(context, Mapping) else None
            )
            captured_agent_pod = (
                context.get("agent_pod") if isinstance(context, Mapping) else None
            )
            captured_actor_shapes_valid = bool(
                all(
                    value is None or isinstance(value, Mapping)
                    for value in (captured_agent, captured_agent_pod)
                )
                and all(
                    not value
                    or (
                        str(value.get(name_key) or "")
                        and str(value.get("pod_uid") or "")
                    )
                    for value, name_key in (
                        (captured_agent, "hostname"),
                        (captured_agent_pod, "pod_name"),
                    )
                    if isinstance(value, Mapping)
                )
            )
            orchestrator_destructive_zero = bool(
                permanent
                and runtime_exposed
                and not local_quiescence
                and not prior_soft_settlement
                and isinstance(context, Mapping)
                and captured_actor_shapes_valid
                and str(context.get("entry_status") or "") == "ended"
                and not context.get("agent_id")
                and not context.get("runtime_attach_token")
                and authoritative_thread.get("agent_id") is None
                and authoritative_thread.get("runtime_attach_token") is None
                and authoritative_thread.get("control_admission_agent_id") is None
                and str(authoritative_thread.get("status") or "") == "ended"
            )
            if runtime_exposed and not (
                local_quiescence
                or prior_soft_settlement
                or orchestrator_destructive_zero
            ):
                # Owner End, offline recovery and a lost response may close
                # admission, but Pod absence/offline status is not proof that
                # tmux/nohup writers in the workspace stopped.  Return the
                # durable in-progress state without staging, snapshotting,
                # revoking or deleting anything.  The exact agent watchdog
                # performs strict local cleanup, appends the acknowledgement,
                # then retries this same immutable retirement.
                if local_runtime_quiesced:
                    raise HTTPException(
                        status_code=409,
                        detail={
                            "code": "pinned_local_quiescence_refused",
                            "message": (
                                "The exact local cleanup acknowledgement was "
                                "not persisted."
                            ),
                        },
                    )
                held_message = why_it_is_held(authoritative_thread)
                return {
                    "status": "ending",
                    "retirement_disposition": settle_status,
                    "retirement_permanent": bool(permanent),
                    **({"message": held_message} if held_message else {}),
                }

            if require_physical_agent_stop and local_runtime_quiesced:
                # The reporting agent's own HTTP response cannot wait for
                # exact deletion of its Pod. Its durable local-zero ACK is
                # now visible; the independent idle reconciler stops the
                # captured Pod and continues this same token after response.
                return _ending_response(retry_after_ms=250)

            try:
                staged_event: dict[str, Any] | None = None
                authoritative_metadata = thread_metadata_object(authoritative_thread)
                # A permanent delete intentionally discards both the runtime
                # and any pending review.  Do not spend minutes materialising
                # a potentially multi-gigabyte overlay only to delete its
                # thread/event rows immediately afterwards, and do not let an
                # unavailable staging backend wedge an otherwise-authorised
                # permanent deletion.  Soft End/Suspend must finish and
                # durably announce staging before settlement reopens Resume.
                if not permanent and authoritative_metadata.get("protected_cloud"):
                    from orchestrator.services.cloud_staging.stage import (
                        stage_thread_cloud_diff,
                        staging_manifest_key,
                    )

                    ro_row = await postgres_db.get_ro_mount_by_thread(thread_id)
                    receipt_present = (
                        authoritative_thread.get("runtime_retirement_stage_receipt")
                        is not None
                    )
                    receipt_valid, receipt_event = _retirement_stage_event_from_receipt(
                        retirement, authoritative_thread, ro_row
                    )
                    if receipt_present and not receipt_valid:
                        raise RuntimeError(
                            "protected retirement stage receipt is inconsistent"
                        )
                    if receipt_valid:
                        # A previous attempt crossed the sole visibility CAS;
                        # workspace/reader cleanup may already have happened.
                        # Reuse the exact receipt and perform no SSH or S3 IO.
                        staged_event = receipt_event
                    else:
                        stage_authority = _capture_cloud_stage_authority(
                            authoritative_thread, ro_row or {}
                        )
                        if stage_authority is None:
                            captured_ro = (retirement.get("context") or {}).get(
                                "protected_ro"
                            )
                            captured_summary = (
                                captured_ro.get("staged_summary")
                                if isinstance(captured_ro, Mapping)
                                else None
                            )
                            manifest_present = bool(
                                isinstance(captured_summary, dict)
                                and await snapshot_service.get_blob(
                                    staging_manifest_key(thread_id, captured_summary)
                                )
                                is not None
                            )
                            pre_staged = None
                            if manifest_present:
                                pre_staged = await postgres_db.publish_quiesced_retirement_existing_stage_receipt(
                                    thread_id,
                                    expected_runtime_generation=str(
                                        retirement["generation"]
                                    ),
                                    expected_retirement_token=str(retirement["token"]),
                                )
                            if pre_staged is None:
                                # A protected create may be ended before workspace
                                # attach or credential delivery.  An engaging (or
                                # fully probed active) reader grant is an external
                                # resource, not process exposure: exact-revoke its
                                # captured attempt before publishing the distinct
                                # zero-stage receipt.  This deliberately does not
                                # run the rest of cleanup before mandatory staging.
                                # A workspace create that never published can
                                # never stage; exact-stop its Pod (and reader
                                # sidecar) first so the receipt can prove it.
                                if await _fence_never_published_protected_workspace(
                                    retirement
                                ):
                                    authoritative_thread = (
                                        await postgres_db.get_thread(thread_id)
                                        or authoritative_thread
                                    )
                                await _revoke_never_delivered_protected_reader(
                                    retirement,
                                    authoritative_thread,
                                    ro_row,
                                )
                                never_engaged = await postgres_db.publish_never_engaged_retirement_stage_receipt(
                                    thread_id,
                                    expected_runtime_generation=str(
                                        retirement["generation"]
                                    ),
                                    expected_retirement_token=str(retirement["token"]),
                                )
                                if never_engaged is None:
                                    raise RuntimeError(
                                        "protected retirement lacks exact staging authority"
                                    )
                            authoritative_thread = (
                                await postgres_db.get_thread(thread_id)
                                or authoritative_thread
                            )
                            receipt_valid, receipt_event = (
                                _retirement_stage_event_from_receipt(
                                    retirement,
                                    authoritative_thread,
                                    await postgres_db.get_ro_mount_by_thread(thread_id),
                                )
                            )
                            if not receipt_valid:
                                raise RuntimeError(
                                    (
                                        "pre-staged retirement receipt is inconsistent"
                                        if pre_staged is not None
                                        else "never-engaged retirement receipt is inconsistent"
                                    )
                                )
                            staged_event = receipt_event
                        else:
                            if str(
                                stage_authority.get("runtime_retirement_token") or ""
                            ) != str(retirement["token"]):
                                raise RuntimeError(
                                    "protected retirement lacks exact staging authority"
                                )
                            stage_result = await stage_thread_cloud_diff(
                                thread_id=thread_id,
                                postgres_db=postgres_db,
                                snapshot_service=snapshot_service,
                                authority=stage_authority,
                                vm_provisioner=vm_provisioner,
                            )
                            if stage_result is None or stage_result.get("skipped") in {
                                "authority_changed",
                                "no_active_mount",
                                "no_workspace",
                            }:
                                raise RuntimeError(
                                    "protected retirement staging remains retryable"
                                )
                            publication = stage_result.get("publication") or {}
                            if not isinstance(
                                publication.get("retirement_stage_receipt"), dict
                            ):
                                raise RuntimeError(
                                    "protected retirement staging has no durable receipt"
                                )
                            if isinstance(stage_result.get("event"), dict):
                                staged_event = dict(stage_result["event"])
                raw_agent_workspace_claim = (
                    context.get("agent_workspace_claim")
                    if isinstance(context, Mapping)
                    else None
                )
                # The retiring agent's own permanent ACK cannot wait for its
                # Pod to be stopped. Any finalizer-protected Pod (claim-bearing,
                # claim-less or warm) is handed to the durable retry, which
                # stops it exactly once the caller exited; deleting the thread
                # now would leave that Pod Terminating with no owner.
                agent_workspace_exit_handoff = bool(
                    permanent
                    and retiring_agent_response_pending
                    and runtime_exposed
                    and local_quiescence
                    and (
                        raw_agent_workspace_claim not in (None, {})
                        or pinned.captured_protected_agent_pod(retirement)
                    )
                )
                await _cleanup_pinned_thread_retirement(
                    retirement,
                    stop_agent_before_workspace=require_physical_agent_stop,
                    cleanup_agent_pod=(
                        require_physical_agent_stop
                        or not runtime_exposed
                        or (
                            permanent
                            and not retiring_agent_response_pending
                            and (
                                agent_local_quiescence
                                or prior_soft_settlement
                                or orchestrator_destructive_zero
                            )
                        )
                    ),
                    defer_agent_workspace_claim_until_caller_exit=(
                        agent_workspace_exit_handoff
                    ),
                )
                if agent_workspace_exit_handoff:
                    return _ending_response(retiring_agent_exit_authorized=True)
                if permanent:
                    from orchestrator.services.thread_uploads import (
                        purge_virtual_workspace_leftover,
                        recorded_virtual_upgrade_bindings,
                    )

                    # A VM upgrade from a virtual Session kept its old files as
                    # the upgrade's fallback. The retirement captured the VM
                    # record; the row's own copy may already be cleared.
                    retired_vm = (
                        context.get("vm") if isinstance(context, Mapping) else None
                    )
                    if not await purge_virtual_workspace_leftover(
                        authoritative_thread,
                        recorded_bindings=recorded_virtual_upgrade_bindings(
                            thread_metadata_object(authoritative_thread),
                            vm=retired_vm if isinstance(retired_vm, dict) else None,
                        ),
                    ):
                        raise RuntimeError(
                            "The old virtual workspace's cleanup remains retryable"
                        )
                    await delete_the_archive_of_the_end(
                        postgres_db, snapshot_service, thread_id
                    )
                    await _delete_auxiliary_state(authoritative_thread)
                    await postgres_db.delete_thread(
                        thread_id,
                        expected_runtime_retirement_token=str(retirement["token"]),
                        expected_runtime_generation=str(retirement["generation"]),
                    )
                else:
                    settled = await postgres_db.settle_pinned_thread_retirement(
                        thread_id,
                        token=str(retirement["token"]),
                        generation=str(retirement["generation"]),
                        final_status=settle_status,
                        staged_event=staged_event,
                    )
                    if not settled:
                        raise RuntimeError("Pinned retirement settlement CAS failed")
                    if not await _complete_retiring_soft_warm_binding_release(
                        retirement
                    ):
                        # Settlement already moved the exact receipt to
                        # ``releasing``. The leader can retry that durable
                        # finalizer obligation, but this request must not claim
                        # the warm pool slot is available yet.
                        raise RuntimeError(
                            "Pinned retirement warm release remains retryable"
                        )
            except HTTPException:
                raise
            except SessionVMSaveDue as exc:
                # It has told the log what an operator has to know.
                raise HTTPException(
                    status_code=503,
                    detail={
                        "code": "pinned_retirement_retry_pending",
                        "message": str(exc),
                    },
                ) from exc
            except Exception as exc:
                if isinstance(exc, SessionDiskStillGoes):
                    logger.info(
                        "Session %s has ended when the disk of its VM is gone",
                        thread_id,
                    )
                else:
                    logger.exception(
                        "Pinned retirement remains retryable for thread %s", thread_id
                    )
                raise HTTPException(
                    status_code=503,
                    detail={
                        "code": "pinned_retirement_retry_pending",
                        "message": "Runtime cleanup is incomplete; retry End.",
                    },
                ) from exc

        result: dict[str, Any] = {"status": "deleted" if permanent else settle_status}
        if include_officer_handoff:
            result["_officer_handoff"] = officer_handoff
        return result

    # Every stateless tier uses the queue lifecycle, including lite sessions.
    # The validator keeps VM/unknown tiers refused while admitting only the
    # narrowed sandbox and lite authority shapes.
    _require_stateless_end_workspace(thread)
    initial_stateless_authority = (
        await postgres_db.get_stateless_thread_lifecycle_authority(thread_id)
    )
    if initial_stateless_authority is None:
        raise HTTPException(status_code=409, detail="Thread lifecycle changed")
    try:
        async with _end_workspace_ownership(
            postgres_db, thread_id, lane="stateless", held=_workspace_lock_held
        ) as cleanup_owner:
            if not cleanup_owner:
                raise HTTPException(
                    status_code=503,
                    detail="Stateless workspace lifecycle lock unavailable",
                )
            fresh_thread = await postgres_db.get_thread(thread_id)
            if fresh_thread is None:
                return {"status": "deleted"}
            _require_stateless_end_workspace(fresh_thread)
            fresh_authority = (
                await postgres_db.get_stateless_thread_lifecycle_authority(thread_id)
            )
            if fresh_authority != initial_stateless_authority:
                raise HTTPException(
                    status_code=409,
                    detail=(
                        "Thread lifecycle generation changed while waiting for "
                        "cleanup ownership"
                    ),
                )
            fresh_metadata = thread_metadata_object(fresh_thread)
            if expected_stateless_retirement_token is not None:
                try:
                    from shared.session_retirement import (
                        stateless_retirement_authority,
                        stateless_retirement_past_residents,
                        stateless_settled_retirement_authority,
                    )

                    expected_marker = stateless_retirement_authority(
                        fresh_metadata
                    ) or stateless_settled_retirement_authority(fresh_metadata)
                    if (
                        expected_stateless_retirement_runtime is not None
                        and "_stateless_workspace_retirement_pending" in fresh_metadata
                        and "retained_startup_attention" not in expected_marker
                    ):
                        expected_marker = stateless_retirement_past_residents(
                            fresh_metadata
                        )
                except RuntimeError as exc:
                    raise HTTPException(
                        409, "Stateless retirement authority changed"
                    ) from exc
                if (
                    expected_marker is None
                    or str(fresh_thread.get("runtime_generation"))
                    != expected_runtime_generation
                    or type(expected_stateless_retirement_token) is not int
                    or expected_marker["terminal_token"]
                    != expected_stateless_retirement_token
                    or expected_marker["permanent"] is not permanent
                    or (
                        expected_stateless_retirement_runtime is None
                        and "initial_creation" not in expected_marker
                    )
                    or (
                        expected_stateless_retirement_runtime is not None
                        and (
                            "initial_creation" in expected_marker
                            or expected_marker.get("runtime_incarnation")
                            != expected_stateless_retirement_runtime
                            or fresh_thread.get("status") != "ended"
                            or fresh_authority.get("unit_kind") != "session_turn"
                            or fresh_authority.get("queue_state") != "done"
                            or fresh_authority.get("leased_by") is not None
                            or fresh_authority.get("lease_token")
                            != expected_stateless_retirement_token
                        )
                    )
                ):
                    raise HTTPException(409, "Stateless retirement authority changed")
            elif expected_runtime_generation is not None and (
                str(fresh_thread.get("runtime_generation"))
                != expected_runtime_generation
            ):
                raise HTTPException(409, "Thread runtime generation changed")
            marker_pending = bool(
                "_stateless_workspace_retirement_pending" in fresh_metadata
            )
            fresh_status = fresh_thread.get("status")
            if (
                fresh_status != initial_status
                and not (permanent and fresh_status == "ended")
                and not marker_pending
            ):
                raise HTTPException(
                    status_code=409,
                    detail=(
                        "Thread lifecycle changed while waiting for cleanup ownership"
                    ),
                )

            result = await _reconcile_stateless_thread_retirement(
                thread_id,
                force=force,
                permanent=permanent,
                ahead_of_permanent_delete=ahead_of_permanent_delete,
                leave_another_claim=leave_another_claim,
                abandon_uploads=abandon_uploads,
            )
            if result.get("state") == "missing":
                return {"status": "deleted"}
            lost_uploads = _names_lost_uploads(
                result.get("lost_uploads"), permanent=permanent
            )

            # These side effects are serialized after the fresh-state check;
            # a stale End can no longer mutate a thread that End->Resume reopened.
            stand_down = await _stand_down(fresh_thread)
            retained = result.get("retained_startup_attention")
            if retained is not None:
                if isinstance(stand_down, dict) and stand_down.get(
                    "blocked_by_in_flight"
                ):
                    raise HTTPException(
                        status_code=503,
                        detail="Retained startup business stand-down remains incomplete",
                    )
                await _settle_retained_startup(
                    thread_id, result, dependencies=dependencies
                )
            if permanent:
                closure = result.get("closure") or {}
                terminal_thread = result.get("thread") or fresh_thread
                # The final transcript is the source of a separately leased
                # session-turn memory obligation. Retirement may remove the
                # runtime workspace, but permanent deletion must retain the
                # DB transcript/config until that obligation is terminal.
                # ``delete_thread`` repeats this under its row locks.
                if await postgres_db.has_unfinished_session_memory_effects(thread_id):
                    raise final_memory_extraction_pending()
                terminal_metadata = thread_metadata_object(terminal_thread)
                terminal_binding = terminal_metadata.get("_workspace_binding") or {}
                terminal_workspace = terminal_metadata.get("workspace_container") or {}
                terminal_backing_id = (
                    closure.get("backing_id")
                    if isinstance(closure, dict) and closure.get("backing_id")
                    else (
                        terminal_binding.get("backing_id")
                        if isinstance(terminal_binding, dict)
                        else None
                    )
                )
                terminal_snapshot_exists = bool(
                    isinstance(closure, dict)
                    and (
                        closure.get("snapshot_restore_required") is True
                        or (
                            isinstance(terminal_workspace, dict)
                            and terminal_workspace.get("_snapshot_restore_required")
                            is True
                        )
                        or (str(terminal_backing_id or "").startswith("k8s-pod:"))
                    )
                    # A Session on a volume keeps its files there: its mark of
                    # sleep names no snapshot.
                    and volume_uid_from_backing(terminal_backing_id) is None
                )
                if terminal_snapshot_exists and not snapshot_service.is_available:
                    raise HTTPException(
                        status_code=503,
                        detail="Terminal workspace snapshot cleanup is unavailable",
                    )
                # The files were on a volume, so the Delete goes on. An archive
                # from before stays without a record, and the clean-up takes
                # none of those.
                store_was_silent = not snapshot_service.is_available and getattr(
                    snapshot_service, "needs_reprobe", False
                )
                if (
                    snapshot_service.is_available
                    and not await snapshot_service.delete_snapshot(
                        thread_id,
                        entity_type="threads",
                    )
                ):
                    # The thread/queue tombstone remains retryable. Never
                    # delete the only ownership row while its terminal S3
                    # prefix may survive indefinitely.
                    raise HTTPException(
                        status_code=503,
                        detail="Terminal workspace snapshot cleanup is incomplete",
                    )
                if declared_thread_workspace_backend(terminal_thread) == "virtual":
                    from orchestrator.services.thread_uploads import (
                        purge_attested_stateless_virtual_workspace,
                    )

                    if not await purge_attested_stateless_virtual_workspace(
                        terminal_thread
                    ):
                        raise HTTPException(
                            status_code=503,
                            detail=("Terminal virtual workspace cleanup is incomplete"),
                        )
                else:
                    from orchestrator.services.thread_uploads import (
                        purge_virtual_workspace_leftover,
                        recorded_virtual_upgrade_bindings,
                    )

                    # An upgraded Session's old virtual files stayed behind as
                    # the upgrade's fallback; nothing reads them once the row
                    # goes.
                    if not await purge_virtual_workspace_leftover(
                        terminal_thread,
                        recorded_bindings=recorded_virtual_upgrade_bindings(
                            terminal_metadata
                        ),
                    ):
                        raise HTTPException(
                            status_code=503,
                            detail=(
                                "The old virtual workspace's cleanup is incomplete"
                            ),
                        )
                from orchestrator.services.stateless_workspace_history_cleanup import (
                    reclaim_stateless_workspace_history,
                )

                if not await reclaim_stateless_workspace_history(
                    postgres_db, container_provisioner, thread_id
                ):
                    raise HTTPException(
                        status_code=503,
                        detail="Historical workspace permanent cleanup is incomplete",
                    )
                await _delete_auxiliary_state(fresh_thread)
                try:
                    await postgres_db.delete_thread(thread_id)
                except SessionMemoryEffectsPending as exc:
                    raise final_memory_extraction_pending() from exc
                if store_was_silent:
                    logger.warning(
                        "Session %s was deleted while the snapshot store did not "
                        "answer: archives of it may still be in the bucket under "
                        "threads/%s/, and nothing removes them any more",
                        thread_id,
                        thread_id,
                    )
                return {"status": "deleted", **lost_uploads}
            return {"status": "ended", **lost_uploads}
    except asyncio.TimeoutError as exc:
        raise HTTPException(
            status_code=503,
            detail="Stateless workspace lifecycle lock acquisition timed out",
        ) from exc


async def _release_retained_job_vm(
    job_id: str,
    vm_ctx: Mapping[str, Any],
    identity: Any,
    retaining: Any | None,
    *,
    marked: bool,
    by_person: bool,
    dependencies: ThreadRetirementDependencies,
) -> None:
    """Release a VM whose disk has an owner of its own, and keep that disk.

    ``retaining`` is the typed admission of a Cancel, a retained Resume or a
    retained workspace. Without it the durable storage reservation keeps the disk.
    """
    postgres_db = dependencies.store
    vm_provisioner = dependencies.vm_provisioner
    recovery_store = dependencies.recovery_store
    if by_person:
        # What the reaper only planned must not hold this one.
        await recovery_store.withdraw_unsent_job_vm_delete(job_id, identity)
    cleanup = retaining
    if cleanup is None:
        cleanup = await acquire_vm_cleanup_permit(
            recovery_store,
            owner_kind="job",
            owner_id=job_id,
            identity=identity,
            source="job_terminal_vm_release",
            purge_disk=False,
        )
    if not cleanup.allowed:
        if cleanup.held_by is not None:
            raise JobVMCleanupStuck(cleanup.held_by)
        raise RuntimeError("job VM cleanup held for workspace recovery")
    if marked and not await postgres_db.bind_terminal_vm_cleanup_admission(
        job_id,
        expected_generation=identity.provision_generation,
        admission_id=cleanup.admission_id,
        pvc_uid=identity.rootdisk_pvc_uid,
    ):
        raise RuntimeError("terminal Job VM cleanup admission changed")
    outcome = None
    disposition = completed_cleanup_outcome(cleanup)
    if disposition is None:
        outcome = await vm_provisioner.release_vm_captured(
            job_id,
            identity,
            ssh_host=vm_ctx.get("ssh_host"),
            ssh_port=vm_ctx.get("ssh_port"),
            purge_disk=False,
            **({"capture_snapshot": False} if retaining is not None else {}),
            **({"stop_without_guest": True} if by_person else {}),
            **vm_cleanup_kwargs(cleanup),
        )
        disposition = outcome.disposition
        if disposition in {"completed", "identity_superseded"}:
            await complete_vm_cleanup_permit(
                recovery_store,
                cleanup,
                outcome=disposition,
                provisioner=vm_provisioner,
            )
    if disposition != "completed":
        raise VMTeardownUnproven(str(disposition), outcome)


async def _has_no_charge(store: Any, job_id: str) -> bool:
    async with store.acquire() as conn:
        return await has_no_charge(conn, job_id)


async def _creation_is_open(store: Any, job_id: str, generation: Any) -> bool:
    async with store.acquire() as conn:
        return await conn.fetchval(
            "SELECT EXISTS(SELECT 1 FROM vm_creation_retries WHERE owner_kind='job' "
            "AND job_id=$1::uuid AND provision_generation::text=$2 "
            "AND resolved_at IS NULL)",
            job_id,
            str(generation),
        )


async def _release_job_vm(
    job: Mapping[str, Any],
    raw_context: Any,
    *,
    by_person: bool,
    as_it_was: Any = None,
    keep_disk: bool,
    dependencies: ThreadRetirementDependencies,
) -> list[str]:
    """Release the VM of an ended Job, and its disk under the Job's policy.

    ``keep_disk`` and ``as_it_was``: see ``free_ended_job_vm``.
    """
    entity_id = str(job["id"])
    postgres_db = dependencies.store
    vm_provisioner = dependencies.vm_provisioner
    recovery_store = dependencies.recovery_store
    _get_vm_context = dependencies.get_vm_context
    _vm_needs_release = dependencies.vm_needs_release
    actions: list[str] = []
    files_are_gone = False

    sleeps = getattr(postgres_db, "job_vm_sleep_is_open", None)
    if (
        isinstance(raw_context, dict)
        and raw_context.get("vm")
        and sleeps is not None
        and await sleeps(entity_id) is True
    ):
        # Its sleep has the VM: it still stops, or its start is given back.
        if by_person:
            raise vm_in_use("sleep")
        from orchestrator.services.vm_idle_lifecycle import JobVMStillStopping

        raise JobVMStillStopping("it still stops or starts for the sleep of the job")

    settled = await job_without_failed_vm(
        job, store=postgres_db, vm_provisioner=vm_provisioner
    )
    if settled is not job:
        actions.append("vm that was never made settled")
        if settled is None:
            return actions
        job = {**settled, "id": entity_id}
        raw_context = job.get("context") or {}
        if isinstance(raw_context, str):
            raw_context = json.loads(raw_context)

    vm_ctx = _get_vm_context(job)
    if (
        not by_person
        and vm_ctx
        and vm_ctx.get("status") == "deleted"
        and was_only_found(vm_ctx)
    ):
        # Its VM was never made. A Cancel may have settled that a moment ago.
        say_that_a_disk_is_left(entity_id, vm_ctx["rootdisk_pvc_uid"])
    terminal_marker = (
        raw_context.get("_job_terminal_vm_cleanup")
        if isinstance(raw_context, dict)
        else None
    )
    pinned_ready_cancel = bool(
        job.get("status") == "cancelled"
        and job.get("execution_lane") == "pinned"
        and isinstance(terminal_marker, dict)
        and terminal_marker.get("retention_policy") == 4
    )
    if pinned_ready_cancel and (
        not isinstance(vm_ctx, dict) or vm_ctx.get("workspace_storage") is not None
    ):
        raise RuntimeError("pinned Ready Cancel retention identity remains held")

    never_issued_terminal = False
    if (
        job.get("status") == "cancelled"
        and isinstance(raw_context, dict)
        and raw_context.get("_vm_job_retained_resume") is not None
    ):
        from orchestrator.services.vm_job_retained_resume import (
            settle_retained_no_compute,
        )

        absent = await settle_retained_no_compute(postgres_db, entity_id)
        if absent is False:
            raise RuntimeError("retained VM Resume terminal remains held")
        if absent is True:
            never_issued_terminal = True
            actions.append("retained vm Resume source absent")
    if (
        not never_issued_terminal
        and job.get("status") == "cancelled"
        and job.get("execution_lane") == "stateless"
        and isinstance(raw_context, dict)
        and raw_context.get("_stateless_cancel_cleanup_pending") is True
        and isinstance(vm_ctx, dict)
        and vm_was_never_sent_for(vm_ctx)
    ):
        # No controller probe can prove this pre-configuration negative.
        # The store commits the exact source and parent under the normal
        # recovery locks; any ambiguity leaves the Cancel marker intact.
        generation = vm_ctx.get("provision_generation")
        try:
            await recovery_store.settle_never_issued_job_terminal(
                entity_id, provision_generation=generation
            )
        except ResourceAdmissionError as exc:
            if by_person and await _creation_is_open(
                postgres_db, entity_id, generation
            ):
                # The next pass over the waiting creations gives it up.
                raise first_vm_is_given_up() from exc
            raise
        never_issued_terminal = True
        actions.append("never-issued vm generation settled")

    # A controller may have stopped the VM and marked its context deleting
    # before the parent admission/compute charge committed. Replay that
    # same exact terminal admission until authenticated absence settles it.
    pending_terminal_vm_cleanup = False
    # Its VM is gone and so is the disk that SRW's own clean-up was to keep.
    disk_is_gone = bool(
        by_person
        and vm_ctx
        and vm_ctx.get("status") == "deleted"
        and vm_ctx.get("rootdisk", "") in (None, "gone")
        and vm_ctx.get("workspace_storage") is None
    )
    if vm_ctx and not never_issued_terminal and not _vm_needs_release(vm_ctx):
        async with postgres_db.acquire() as conn:
            pending_terminal_vm_cleanup = bool(
                await conn.fetchval(
                    "SELECT EXISTS(SELECT 1 FROM vm_workspace_cleanup_admissions "
                    "WHERE owner_kind='job' AND owner_id=$1::uuid "
                    "AND source=ANY($3::text[]) "
                    "AND pvc_uid::text IS NOT DISTINCT FROM $2::text "
                    "AND completed_at IS NULL)",
                    entity_id,
                    vm_ctx.get("rootdisk_pvc_uid"),
                    ["job_terminal_vm_release"]
                    + ["lifecycle_vm_delete", *VM_RECYCLE_SOURCES] * disk_is_gone,
                )
            )

    if not never_issued_terminal and (
        _vm_needs_release(vm_ctx) or pending_terminal_vm_cleanup
    ):
        if vm_provisioner.lifecycle_available:
            teardown_identity = await vm_provisioner.capture_vm_teardown_identity(
                entity_id
            )
            retaining = None
            if pinned_ready_cancel or (
                (
                    job.get("status") == "cancelled"
                    or raw_context.get("_vm_job_retained_resume") is not None
                )
                and job.get("execution_lane") == "stateless"
                and not job.get("parent_job_id")
                and vm_ctx.get("workspace_storage") is None
                # What keeps the disk of a cancelled Job stands on its charge.
                and not await _has_no_charge(postgres_db, entity_id)
            ):
                from orchestrator.services.vm_job_retained_resume import (
                    acquire_retained_terminal_cleanup,
                )

                retaining = await acquire_retained_terminal_cleanup(
                    recovery_store,
                    vm_provisioner,
                    job_id=entity_id,
                    identity=teardown_identity,
                )
                if retaining is not None and not retaining.allowed:
                    raise RuntimeError("job VM cancel retention remains held")
                if pinned_ready_cancel and retaining is None:
                    raise RuntimeError("pinned Ready Cancel retention remains held")
            if (
                retaining is None
                and vm_ctx.get("workspace_storage") is not None
                # The context is a hint; only the durable reservation can
                # authorize keeping this rootdisk after terminal compute.
                and await vm_provisioner._storage_context(entity_id) is None
            ):
                raise RuntimeError("VM retained storage authority is unavailable")
            from orchestrator.services.vm_idle_lifecycle import (
                retained_terminal_rootdisk,
            )

            if await retained_terminal_rootdisk(
                postgres_db,
                job_id=entity_id,
                generation=teardown_identity.provision_generation,
                pvc_uid=teardown_identity.rootdisk_pvc_uid,
            ):
                raise RuntimeError(
                    "terminal VM rootdisk belongs to idle review release"
                )
            if retaining is None and vm_ctx.get("workspace_storage") is None:
                if disk_is_gone:
                    await replace_stuck_job_vm_cleanup(
                        postgres_db,
                        recovery_store,
                        job_id=entity_id,
                        identity=teardown_identity,
                        as_it_was=as_it_was,
                    )
                elif by_person:
                    # What the reaper has begun for this VM goes on in this one.
                    await recovery_store.take_back_job_vm_cleanup(
                        entity_id, teardown_identity
                    )
                freed = await free_ended_job_vm(
                    postgres_db,
                    recovery_store,
                    vm_provisioner,
                    job_id=entity_id,
                    identity=teardown_identity,
                    by_person=by_person,
                    as_it_was=as_it_was,
                    keep_disk=keep_disk,
                )
                if freed.disposition != "completed":
                    raise VMTeardownUnproven(freed.disposition, freed.outcome)
                files_are_gone = not freed.disk_kept
                actions.append(
                    "vm compute released; rootdisk retained"
                    if freed.disk_kept
                    else "vm released"
                )
            else:
                await _release_retained_job_vm(
                    entity_id,
                    vm_ctx,
                    teardown_identity,
                    retaining,
                    marked=isinstance(raw_context, dict)
                    and raw_context.get("_job_terminal_vm_cleanup") is not None,
                    by_person=by_person,
                    dependencies=dependencies,
                )
                files_are_gone = retaining is None
                actions.append(
                    "vm compute released; rootdisk retained"
                    if retaining is not None
                    else "vm released"
                )

    if (
        job.get("execution_lane") == "stateless"
        and raw_context.get("_stateless_delete_pending") is True
        and raw_context.get("_vm_job_retained_resume") is not None
        and isinstance(terminal_marker, dict)
    ):
        # Delete may reach a completed retained continuation before the
        # ordinary approval reaper. Close only that bound, settled compute
        # permit before purging its disk and retiring the audit owner.
        if not await postgres_db.complete_terminal_vm_cleanup_marker(
            entity_id,
            expected_generation=terminal_marker.get("provision_generation"),
        ):
            raise RuntimeError("retained VM Delete terminal marker remains held")

    if (
        job.get("execution_lane") == "stateless"
        and raw_context.get("_stateless_delete_pending") is True
    ) or (
        job.get("execution_lane") == "pinned"
        and raw_context.get("_pinned_retained_delete_pending") is True
    ):
        from orchestrator.services.vm_job_retained_disk_purge import (
            acquire_job_retained_disk_purge,
            execute_job_retained_disk_purge,
        )

        from orchestrator.services.vm_job_retained_resume import (
            complete_retained_cancel,
            retained_delete_identity,
        )

        if raw_context.get("_vm_job_retained_resume") is not None:
            if not await complete_retained_cancel(
                postgres_db, entity_id, clear_pending=False
            ):
                raise RuntimeError("retained VM Delete terminal remains held")
        identity = (
            await vm_provisioner.capture_vm_teardown_identity(entity_id)
            if job.get("execution_lane") == "pinned"
            else await retained_delete_identity(postgres_db, entity_id)
        )
        if identity is None and vm_ctx:
            identity = await vm_provisioner.capture_vm_teardown_identity(entity_id)
        purge = (
            None
            if identity is None
            else await acquire_job_retained_disk_purge(
                recovery_store, job_id=entity_id, identity=identity
            )
        )
        if job.get("execution_lane") == "pinned" and purge is None:
            raise RuntimeError("pinned Ready retained disk Delete remains held")
        if purge is not None:
            await execute_job_retained_disk_purge(
                recovery_store,
                vm_provisioner,
                job_id=entity_id,
                identity=identity,
                permit=purge,
            )
            actions.append("retained vm rootdisk permanently deleted")

    if (
        by_person
        and (vm_ctx or raw_context.get("last_vm"))
        and vm_provisioner.lifecycle_available
    ):
        fresh = await postgres_db.get_job(entity_id) or {}
        # Also a disk whose VM is gone, saved or not. The clean-up above may
        # have kept it a moment ago.
        vm_ctx = _get_vm_context(fresh)
        if (
            not _vm_needs_release(vm_ctx)
            and vm_ctx.get("workspace_storage") is None
            and (
                vm_ctx.get("rootdisk") == "kept"
                or vm_ctx.get("status") == "deleted"
                and (
                    "rootdisk" not in vm_ctx
                    and await recovery_store.recycle_kept_disk(
                        entity_id, vm_ctx.get("rootdisk_pvc_uid")
                    )
                    or await recovery_store.delete_vm_left_open(
                        entity_id, vm_ctx.get("rootdisk_pvc_uid")
                    )
                )
            )
        ):
            identity = await vm_provisioner.capture_vm_teardown_identity(entity_id)
            permit, retained = await admit_job_disk_purge(
                recovery_store,
                job_id=entity_id,
                identity=identity,
                with_job=True,
                as_it_was=as_it_was,
            )
            if not permit.allowed:
                raise RuntimeError("kept Job VM rootdisk purge remains held")
            disposition = await purge_job_vm_disk(
                recovery_store,
                vm_provisioner,
                job_id=entity_id,
                identity=identity,
                permit=permit,
                retained=retained,
            )
            if disposition != "completed":
                raise RuntimeError(
                    "kept Job VM rootdisk purge remains " + str(disposition)
                )
            actions.append("kept vm rootdisk permanently deleted")
        elif fresh.get("status") in WAITING_JOB_STATUSES:
            # Its VM is gone and its files are given up, so it must not start
            # again. PostgreSQL also lets the row go only then. The Delete prunes
            # the checkpoints itself, when all of the workspace is gone.
            # False: somebody else has ended it meanwhile. A Resume that came after
            # this clean-up took the files is too late: the Job would go on without
            # them, and nobody would be told.
            await postgres_db.cancel_job(
                entity_id,
                prune_checkpoints=False,
                for_delete=True,
                as_it_was=None if files_are_gone else as_it_was,
            )
    return actions


async def _release_job_container(
    entity_id: str,
    job: Mapping[str, Any],
    *,
    by_person: bool = False,
    dependencies: ThreadRetirementDependencies,
) -> list[str]:
    """Release the workspace container of an ended Job, saved first.

    ``by_person``: see :func:`archive_and_cleanup_workspace`. The old container
    of an upgraded Job is not saved then: its files go with the Job.
    """
    ws_ctx = dependencies.get_container_context(job)
    container_provisioner = dependencies.container_provisioner
    docker_provisioner = dependencies.docker_provisioner
    actions: list[str] = []

    if (
        ws_ctx
        and set(ws_ctx) <= {"error", "status"}
        and isinstance(ws_ctx.get("error"), str)
    ):
        # The cluster refused the Pod, so the Job holds only that error and
        # its creation (with any PVC) waits for the sweep. Settle it here;
        # the reconciliation proves the Pod absent first. A PVC it just
        # deleted can stay Terminating for a moment, so try a few times.
        for attempt in range(3):
            if attempt:
                await asyncio.sleep(2)
            cancelled = (
                await container_provisioner.request_workspace_creation_cancellation(
                    WorkspaceOwner.job(entity_id),
                    target_disposition="deleted",
                    reclaim_shared_resources=True,
                )
            )
            if (
                cancelled is None
                or cancelled.get("reconciliation_outcome") == "aborted"
            ):
                break
        if cancelled is not None:
            if cancelled.get("reconciliation_outcome") != "aborted":
                raise RuntimeError(
                    "Refused Kubernetes workspace creation is still settling"
                )
            actions.append("refused k8s workspace creation settled")

    # Workspace container cleanup (snapshot + delete)
    if ws_ctx and ws_ctx.get("status") not in (
        "deleted",
        "deleting",
        "released",
        None,
    ):
        if ws_ctx.get("provisioner") == "docker":
            released = await docker_provisioner.release_workspace(entity_id)
            if not released:
                raise RuntimeError(
                    "Docker workspace authority retirement is incomplete"
                )
            actions.append("docker workspace authority retired")
        else:
            owner = WorkspaceOwner.job(entity_id)
            runtime = ws_ctx.get(WORKSPACE_RUNTIME_INCARNATION_KEY)
            replay = (
                await container_provisioner.replay_terminal_workspace_cleanup(
                    owner, expected_runtime_incarnation=str(runtime)
                )
                if runtime is not None
                else None
            )
            vm_archive = only_the_archive_has_the_vm(job)
            if replay is not None:
                released = replay.settled
            elif by_person and unsaved_workspace_record(job.get("context")) is not None:
                # A person deletes the job with the files that could not be
                # saved: no other try.
                released = await discard_unsaved_workspace(
                    container_provisioner, dependencies.store, entity_id, str(runtime)
                )
            elif (
                # ``ws_ctx`` is the job's row as this teardown read it. The idle
                # snapshot is the last whole copy; this Pod is only partly
                # restored.
                ws_ctx.get(WORKSPACE_SNAPSHOT_RESTORE_REQUIRED_KEY) is True
                or (by_person and vm_archive)
            ):
                released = await container_provisioner.release_workspace(
                    owner,
                    teardown_identity=(
                        await container_provisioner.capture_terminal_workspace_identity(
                            owner
                        )
                    ),
                    strict=True,
                    capture_snapshot=False,
                    require_snapshot=False,
                )
            else:
                # Where the current archive holds the VM the job went on in, the
                # container's goes beside that one.
                outcome = await release_finished_job_workspace(
                    container_provisioner,
                    dependencies.store,
                    entity_id,
                    None if runtime is None or by_person else str(runtime),
                    history_only=vm_archive,
                )
                if outcome == KEPT:
                    # The job's end is done with it; the lifecycle tick saves the
                    # files later, or its time runs out.
                    actions.append(KEPT_ACTION)
                    return actions
                released = outcome == RELEASED
            if not released:
                incomplete = "Kubernetes workspace exact teardown is incomplete"
                # Only a Delete tells it to somebody.
                if (
                    by_person
                    and runtime is not None
                    and await container_provisioner.workspace_still_runs(
                        owner, runtime_incarnation=str(runtime)
                    )
                ):
                    raise WorkspaceStillRuns(incomplete)
                raise RuntimeError(incomplete)
            actions.append("k8s workspace released")
    return actions


async def archive_and_cleanup_workspace(
    job_id: str,
    *,
    by_person: bool = False,
    as_it_was: Any = None,
    dependencies: ThreadRetirementDependencies,
) -> list[str]:
    """Retire a Job's workspace compute under its admitted storage policy.

    Centralized cleanup for job completion, cancellation and cascade cleanup.
    Provisioners handle snapshot-before-delete where required. Typed
    never-Ready VM Cancel retention skips snapshot capture, keeps the exact
    rootdisk and releases compute; permanent Delete needs separate durable
    purge authority.

    Not for a Session: End and Delete of one go through ``pinned_retirement``
    or ``reconcile_stateless_thread_retirement``.

    A container workspace without a volume whose files could not be saved is
    kept (``unsaved_workspace``), and this returns normally.

    Args:
        job_id: Job UUID.
        by_person: A person deletes the Job for good. A VM whose guest does not
            answer is then stopped from outside, and no save holds the Job.
        as_it_was: That Delete is refused when the Job was resumed since
            (``job_vm_without_charge.AsItWas``).

    Returns:
        List of action descriptions for logging.
    """

    actions: list[str] = []
    job = await dependencies.store.get_job(job_id)
    if not job:
        return actions
    raw_context = job.get("context") or {}
    if isinstance(raw_context, str):
        try:
            raw_context = json.loads(raw_context)
        except (TypeError, ValueError):
            raw_context = {}
    if (
        job.get("parent_job_id")
        and isinstance(raw_context, dict)
        and raw_context.get("inherits_parent_workspace") is True
    ):
        # Inherited subjobs carry a diagnostic copy of the root runtime,
        # but the stable Pod/VM/Docker owner remains the root job. A child
        # terminal transition owns only its worktree/claim—not namespace-
        # wide credential retirement or compute deletion.
        actions.append("inherited workspace retained by root owner")
        return actions
    # The old container of an upgraded Job goes first and the VM last. Both
    # archives have the same name, and the later work is in the VM: the
    # upgrade copies nothing. Each side gets a try of its own.
    failures: list[Exception] = []
    try:
        actions += await _release_job_container(
            job_id, job, by_person=by_person, dependencies=dependencies
        )
    except Exception as exc:
        failures.append(exc)
    try:
        actions += await _release_job_vm(
            {**job, "id": job_id},
            raw_context,
            by_person=by_person,
            as_it_was=as_it_was,
            # The archive of a container that is still to be saved will replace
            # the one of the VM.
            keep_disk=(bool(failures) or KEPT_ACTION in actions) and not by_person,
            dependencies=dependencies,
        )
    except Exception as exc:
        failures.append(exc)
    if len(failures) > 1:
        stuck = any(isinstance(failure, JobVMCleanupStuck) for failure in failures)
        raise (JobVMCleanupStuck if stuck else RuntimeError)(
            "; ".join(map(str, failures))
        ) from failures[-1]
    if failures:
        if isinstance(failures[0], JobVMSaveDue):
            failures[0].actions = actions
        raise failures[0]

    return actions


async def suspend_thread_resources(
    thread_id: str,
    *,
    dependencies: ThreadRetirementDependencies,
) -> None:
    """Suspend a thread's workspace to S3 and release the agent pod.

    Used for agent-initiated `ended` transitions where the user has not
    asked to destroy data — idle timeout, drain, watchdog, WS disconnect.
    Preserves the workspace via S3 snapshot so /resume can restore it
    later (resume already routes through restore_thread_workspace when
    it sees workspace_container.status == 'suspended').

    Falls back gracefully if the suspension service is disabled or the
    snapshot fails: the workspace stays alive (reconciler will reap it
    eventually) but we still delete the agent pod so the slot frees.
    """

    _threads_suspending = dependencies.threads_suspending
    logger = dependencies.logger
    _suspend_thread_resources_inner = partial(
        suspend_thread_resources_inner, dependencies=dependencies
    )

    if thread_id in _threads_suspending:
        logger.info(
            "Thread %s: suspend already in flight — skipping duplicate", thread_id
        )
        return
    _threads_suspending.add(thread_id)
    try:
        await _suspend_thread_resources_inner(thread_id)
    finally:
        _threads_suspending.discard(thread_id)


async def suspend_thread_resources_inner(
    thread_id: str,
    *,
    dependencies: ThreadRetirementDependencies,
) -> None:
    postgres_db = dependencies.store
    agent_provisioner = dependencies.agent_provisioner
    persistent_provisioner = dependencies.persistent_provisioner
    docker_provisioner = dependencies.docker_provisioner
    workspace_suspension_service = dependencies.workspace_suspension_service
    logger = dependencies.logger

    thread = await postgres_db.get_thread(thread_id)

    if thread is not None and thread.get("execution_lane") == "stateless":
        # Queue-served physical sessions require the terminal claimant /
        # resident / runtime protocol. Legacy suspension must not fall through
        # to name-only agent deletion when the central service refuses it.
        logger.info(
            "Skipping legacy resource suspension for stateless thread %s",
            thread_id,
        )
        return
    suspended = False
    metadata = thread_metadata_object(thread or {})
    workspace = metadata.get("workspace_container") or {}
    if workspace.get("provisioner") == "docker":
        # Static Docker suspension cannot destroy the process namespace.  It
        # must nevertheless retire and independently prove zero repo-scoped
        # ssh-agents before the persistent runtime Pod is removed.  The deploy
        # key remains server-side and can be delivered again on a supported
        # resume; only this resident bearer process is retired.
        try:
            if not await docker_provisioner.release_thread_workspace(thread_id):
                logger.error(
                    "Docker workspace authority retirement failed for ended thread %s",
                    thread_id,
                )
        except Exception:
            logger.exception(
                "Docker workspace authority retirement raised for ended thread %s",
                thread_id,
            )
    else:
        try:
            if workspace_suspension_service.is_enabled:
                suspended = await workspace_suspension_service.suspend_thread_workspace(
                    thread_id
                )
        except Exception:
            logger.exception("Workspace suspend failed for thread %s", thread_id)

    if suspended:
        # suspend_thread_workspace already deletes the agent pod.
        return

    logger.warning(
        "Workspace suspend unavailable or failed for thread %s — keeping "
        "workspace alive (reconciler will reap) but deleting the agent pod",
        thread_id,
    )
    # Pods from BOTH provisioners: a thread can have a pool pod from a normal
    # attach and a dedicated persistent one from the officer watchdog's respawn.
    # But NOT the persistent PVC: suspend serves resumable threads, and for a
    # dedicated pod that PVC is the workspace itself.
    try:
        if agent_provisioner.is_available:
            await agent_provisioner.delete_agent_pod_by_thread(thread_id)
    except Exception:
        logger.exception("Agent pod cleanup failed for thread %s", thread_id)
    try:
        if persistent_provisioner.is_available:
            await persistent_provisioner.delete_agent_pod(thread_id)
    except Exception:
        logger.exception("Persistent pod cleanup failed for thread %s", thread_id)


@dataclass(frozen=True, slots=True)
class ThreadRetirementOperations:
    """Bound operation set used by HTTP, Officer and reconciliation callers."""

    dependencies: ThreadRetirementDependencies

    async def archive_and_cleanup_workspace(
        self, job_id: str, *, by_person: bool = False, as_it_was: Any = None
    ) -> list[str]:
        return await archive_and_cleanup_workspace(
            job_id,
            by_person=by_person,
            as_it_was=as_it_was,
            dependencies=self.dependencies,
        )

    async def suspend_thread_resources(self, thread_id: str) -> None:
        await suspend_thread_resources(thread_id, dependencies=self.dependencies)

    def stateless_retirement_marker(self, thread: dict[str, Any]) -> dict[str, Any]:
        return stateless_retirement_marker(thread)

    async def thread_turn_in_flight(self, thread: dict[str, Any]) -> bool:
        return await thread_turn_in_flight(thread, dependencies=self.dependencies)

    async def reconcile_stateless_thread_retirement(
        self, thread_id: str, *, force: bool, permanent: bool
    ) -> dict[str, Any]:
        return await reconcile_stateless_thread_retirement(
            thread_id,
            force=force,
            permanent=permanent,
            dependencies=self.dependencies,
        )

    async def end_thread_flow(
        self,
        thread_id: str,
        thread: dict[str, Any],
        **kwargs: Any,
    ) -> dict[str, Any]:
        return await end_thread_flow(
            thread_id, thread, dependencies=self.dependencies, **kwargs
        )


__all__ = [
    "ThreadRetirementDependencies",
    "ThreadRetirementOperations",
    "archive_and_cleanup_workspace",
    "end_thread_flow",
    "idle_release_stop_reason",
    "reconcile_stateless_thread_retirement",
    "stateless_retirement_marker",
    "suspend_thread_resources",
    "suspend_thread_resources_inner",
    "thread_turn_in_flight",
]
