"""Completion effect-journal and workspace-teardown adapters."""

from __future__ import annotations

from collections.abc import Callable, Coroutine, Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
import logging
from typing import Any
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

from orchestrator.database.unsaved_workspace import unsaved_workspace_record
from orchestrator.services.completion_effect_policy import COMPLETION_EFFECT_INDEX
from orchestrator.services.container_provisioner import (
    WORKSPACE_RUNTIME_INCARNATION_KEY,
    WorkspaceTeardownIdentity,
)
from orchestrator.services.job_vm_final_save import (
    FreedJobVM,
    JobVMSaveDue,
    free_ended_job_vm,
    only_the_archive_has_the_vm,
)
from orchestrator.services.vm_workspace_recovery_store import (
    CleanupPermit,
    bind_vm_cleanup_permit,
    vm_cleanup_kwargs,
    cleanup_intent_digest,
    completed_cleanup_outcome,
    complete_vm_cleanup_permit,
    prepare_vm_cleanup_resource,
)
from orchestrator.services.unsaved_workspace import (
    KEPT,
    KEPT_ACTION,
    KeepUnsavedWorkspace,
)
from orchestrator.services.workspace_lifecycle import WorkspaceOwner
from orchestrator.services.workspace_suspension import (
    WORKSPACE_SNAPSHOT_RESTORE_REQUIRED_KEY,
)
from orchestrator.services.completion_teardown_replay import (
    CancelledContainerCompletionReplay,
)

VM_SAVE_IS_DUE = "vm kept, save is due"


@dataclass(frozen=True, slots=True)
class CompletionEffectDependencies:
    """Workspace authorities used only by the S36 external effect adapter."""

    store: Any
    container_provisioner: Any
    vm_provisioner: Any
    get_container_context: Callable[[Mapping[str, Any]], Mapping[str, Any]]
    get_vm_context: Callable[[Mapping[str, Any]], Mapping[str, Any]]
    archive_and_cleanup_workspace: Callable[[str], Coroutine[Any, Any, list[str]]]
    s36_exact_absence_timeout_seconds: Callable[[], float]
    logger: logging.Logger
    recovery_store: Any


def _disposition(actions: list[str]) -> str:
    """Whether a finished teardown released the workspace or kept it."""
    return KEPT if KEPT_ACTION in actions else "completed"


def completion_effect_dedup_key(
    effect_runner: Any,
    effect_name: str,
    job_id: str,
) -> str:
    """Return the stable notification key for one journalled effect attempt."""

    command_id = (
        getattr(effect_runner, "command_id", None)
        if effect_runner is not None
        else None
    )
    if command_id:
        return f"{effect_name}:{command_id}"
    return f"{effect_name}:{job_id}:{uuid4()}"


async def run_completion_effect(
    effect_runner: Any | None,
    name: str,
    group: str,
    callback: Callable[[], Coroutine[Any, Any, Any]],
    *,
    retry_on_error: bool = False,
    error_output: Callable[[BaseException], Any] | None = None,
    retry_if: Callable[[Any], bool] | None = None,
    supersede_if: Callable[[Any], bool] | None = None,
    depends_on_groups: tuple[str, ...] = (),
    transactional: bool = False,
    effect_timeout_seconds: float | None = None,
    command_lease_seconds: float | None = None,
) -> Any:
    """Run a legacy callback directly or through the durable effect journal."""

    if effect_runner is None:
        return await callback()
    if (name, group) not in COMPLETION_EFFECT_INDEX:
        raise RuntimeError(f"unregistered completion effect {group}/{name}")
    run_effect = (
        getattr(effect_runner, "run_transactional", effect_runner.run)
        if transactional
        else effect_runner.run
    )
    return await run_effect(
        name=name,
        group=group,
        callback=callback,
        retry_on_error=retry_on_error,
        error_output=error_output,
        retry_if=retry_if,
        supersede_if=supersede_if,
        depends_on_groups=depends_on_groups,
        effect_timeout_seconds=effect_timeout_seconds,
        command_lease_seconds=command_lease_seconds,
    )


async def run_completion_workspace_teardown(
    job_id: str,
    effect_runner: Any | None,
    *,
    dependencies: CompletionEffectDependencies,
    cancelled_container_replay: CancelledContainerCompletionReplay | None = None,
) -> dict[str, Any]:
    """Run S36 under its durable report-order/admission authorization.

    The authorization transaction cannot span external archive/delete I/O. It
    therefore installs a pending-effect marker under the jobs-row lock before
    any backend is touched. A higher report that acquired the same lock first
    makes this S36 a durable handoff with no external calls.

    Every command-backed backend uses this same journal and authorization.
    Kubernetes and authenticated KubeVirt resources retain immutable teardown
    identities (including both resources after a workspace-to-VM upgrade).
    Docker and the default-off route keep their historical cleanup call.
    """
    postgres_db = dependencies.store
    container_provisioner = dependencies.container_provisioner
    vm_provisioner = dependencies.vm_provisioner
    _get_container_context = dependencies.get_container_context
    _get_vm_context = dependencies.get_vm_context
    _archive_and_cleanup_workspace = dependencies.archive_and_cleanup_workspace
    _COMPLETION_S36_EXACT_ABSENCE_TIMEOUT_SECONDS = (
        dependencies.s36_exact_absence_timeout_seconds()
    )
    logger = dependencies.logger
    recovery_store = dependencies.recovery_store

    async def _archive_and_teardown_workspace() -> dict[str, Any]:
        try:
            cleanup_request_namespace = UUID(str(effect_runner.command_id))
        except (AttributeError, TypeError, ValueError):
            cleanup_request_namespace = uuid5(
                NAMESPACE_URL, f"completion-cleanup:{job_id}"
            )

        def _pvc_uuid(pvc_uid: Any) -> UUID | None:
            try:
                return UUID(str(pvc_uid)) if pvc_uid is not None else None
            except (TypeError, ValueError, AttributeError):
                return None

        def _cleanup_request_id(resource: str, pvc_uid: UUID | None) -> UUID:
            return uuid5(cleanup_request_namespace, f"{resource}:{pvc_uid or 'none'}")

        async def _admit_destructive_cleanup(
            pvc_uid: Any,
            *,
            resource: str,
            intent: Mapping[str, Any],
        ) -> Any:
            parsed_pvc_uid = _pvc_uuid(pvc_uid)
            request_id = _cleanup_request_id(resource, parsed_pvc_uid)
            resource_intent = {
                **intent,
                "owner_kind": "job",
                "owner_id": job_id,
                "pvc_uid": str(parsed_pvc_uid or ""),
                "resource": resource,
                "source": "completion_workspace_teardown",
            }
            if cancelled_container_replay is not None:
                if (
                    effect_runner is not None
                    or resource != "legacy_workspace"
                    or job_id != str(cancelled_container_replay.job_id)
                    or request_id != cancelled_container_replay.request_id
                    or cleanup_intent_digest(resource_intent)
                    != cancelled_container_replay.intent_digest
                    or parsed_pvc_uid is not None
                ):
                    raise RuntimeError("completion teardown replay identity changed")
                permit = (
                    await recovery_store.acquire_cancelled_container_completion_replay(
                        cancelled_container_replay
                    )
                )
            else:
                permit = await recovery_store.acquire_cleanup_permit(
                    owner_kind="job",
                    owner_id=UUID(job_id),
                    pvc_uid=parsed_pvc_uid,
                    request_id=request_id,
                    source="completion_workspace_teardown",
                    intent_digest=cleanup_intent_digest(resource_intent),
                )
            if not permit.allowed:
                raise RuntimeError(
                    "workspace teardown held for unresolved workspace recovery"
                )
            bound = bind_vm_cleanup_permit(
                permit, request_id=request_id, intent=resource_intent
            )
            if resource == "vm":
                await prepare_vm_cleanup_resource(recovery_store, bound)
            return bound

        async def _complete_destructive_cleanup(permit: Any, outcome: str) -> None:
            if cancelled_container_replay is not None:
                if (
                    outcome != "completed"
                    or getattr(permit, "admission_id", None)
                    != cancelled_container_replay.admission_id
                    or not await recovery_store.complete_cancelled_container_completion_replay(
                        cancelled_container_replay
                    )
                ):
                    raise RuntimeError(
                        "completion teardown replay acknowledgement refused"
                    )
                return
            admission_id = getattr(permit, "admission_id", None)
            if admission_id is not None:
                intent = (getattr(permit, "parent_cleanup", None) or {}).get("intent")
                if isinstance(intent, Mapping) and intent.get("resource") == "vm":
                    await complete_vm_cleanup_permit(
                        recovery_store,
                        permit,
                        outcome=outcome,
                        provisioner=vm_provisioner,
                    )
                else:
                    await recovery_store.complete_cleanup_permit(
                        admission_id, outcome=outcome
                    )

        async def _release_captured_vm(
            intent: Mapping[str, Any], *, keep_disk: bool
        ) -> FreedJobVM:
            from orchestrator.services.vm_provisioner import VMTeardownIdentity

            generation = intent.get("provision_generation")
            vm_uid = intent.get("vm_uid")
            rootdisk_uid = intent.get("rootdisk_pvc_uid")
            ssh_host = intent.get("ssh_host")
            ssh_port = intent.get("ssh_port")
            ssh_host_key_fingerprint = intent.get("ssh_host_key_fingerprint")
            if not isinstance(generation, str) or str(UUID(generation)) != generation:
                raise RuntimeError(
                    "VM teardown intent has invalid provision generation"
                )
            for label, value in (
                ("VM UID", vm_uid),
                ("rootdisk PVC UID", rootdisk_uid),
            ):
                if value is not None and (
                    not isinstance(value, str)
                    or not value
                    or value != value.strip()
                    or len(value) > 256
                    or any(character.isspace() for character in value)
                ):
                    raise RuntimeError(f"VM teardown intent has invalid {label}")
            if ssh_host is not None and (
                not isinstance(ssh_host, str) or not ssh_host or len(ssh_host) > 512
            ):
                raise RuntimeError("VM teardown intent has invalid SSH host")
            if ssh_port is not None and (
                isinstance(ssh_port, bool)
                or not isinstance(ssh_port, int)
                or not 1 <= ssh_port <= 65535
            ):
                raise RuntimeError("VM teardown intent has invalid SSH port")
            identity = VMTeardownIdentity(
                provision_generation=generation,
                vm_uid=vm_uid,
                rootdisk_pvc_uid=rootdisk_uid,
                ssh_host=ssh_host,
                ssh_port=ssh_port,
                ssh_host_key_fingerprint=ssh_host_key_fingerprint,
            )
            from orchestrator.services.vm_job_retained_resume import (
                acquire_retained_terminal_cleanup,
                complete_retained_cancel,
            )

            retained = await acquire_retained_terminal_cleanup(
                recovery_store,
                vm_provisioner,
                job_id=job_id,
                identity=identity,
            )
            if retained is not None:
                if not isinstance(retained, CleanupPermit) or not retained.allowed:
                    raise RuntimeError("retained terminal cleanup held")
                parent = retained.parent_cleanup
                if (
                    not isinstance(parent, Mapping)
                    or not isinstance(parent.get("intent"), Mapping)
                    or parent["intent"].get("purge_disk") is not False
                ):
                    raise RuntimeError("retained terminal cleanup identity changed")
                replayed = completed_cleanup_outcome(retained)
                if replayed is not None:
                    if replayed != "completed":
                        raise RuntimeError("retained terminal cleanup held")
                    await complete_vm_cleanup_permit(
                        recovery_store,
                        retained,
                        outcome="completed",
                        provisioner=vm_provisioner,
                    )
                    if (
                        await complete_retained_cancel(
                            postgres_db,
                            job_id,
                            clear_pending=False,
                        )
                        is not True
                    ):
                        raise RuntimeError("retained terminal proof incomplete")
                    return FreedJobVM("completed")
                if (
                    await prepare_vm_cleanup_resource(
                        recovery_store,
                        retained,
                    )
                    is None
                ):
                    raise RuntimeError("retained terminal charge unproven")
                outcome = await vm_provisioner.release_vm_captured(
                    job_id,
                    identity,
                    ssh_host=ssh_host,
                    ssh_port=ssh_port,
                    purge_disk=False,
                    capture_snapshot=False,
                    **vm_cleanup_kwargs(retained),
                )
                if outcome.disposition == "completed":
                    await complete_vm_cleanup_permit(
                        recovery_store,
                        retained,
                        outcome="completed",
                        provisioner=vm_provisioner,
                    )
                    if (
                        await complete_retained_cancel(
                            postgres_db,
                            job_id,
                            clear_pending=False,
                        )
                        is not True
                    ):
                        raise RuntimeError("retained terminal proof incomplete")
                return FreedJobVM(outcome.disposition, outcome)
            if (
                not isinstance(ssh_host_key_fingerprint, str)
                or not ssh_host_key_fingerprint.startswith("SHA256:")
                or any(character.isspace() for character in ssh_host_key_fingerprint)
            ):
                raise RuntimeError("VM teardown intent has invalid SSH host key")
            from orchestrator.services.vm_idle_lifecycle import (
                retained_terminal_rootdisk,
            )

            if await retained_terminal_rootdisk(
                postgres_db,
                job_id=job_id,
                generation=generation,
                pvc_uid=rootdisk_uid,
            ):
                raise RuntimeError("terminal_retention_unknown: exact rootdisk held")
            if not await recovery_store.cleanup_was_admitted(
                owner_kind="job",
                owner_id=UUID(job_id),
                request_id=_cleanup_request_id("vm", _pvc_uuid(rootdisk_uid)),
            ):
                return await free_ended_job_vm(
                    postgres_db,
                    recovery_store,
                    vm_provisioner,
                    job_id=job_id,
                    identity=identity,
                    keep_disk=keep_disk,
                )
            # The version before this one admitted the purge of this VM here, and
            # may have sent it. It goes on under its own request.
            cleanup = await _admit_destructive_cleanup(
                rootdisk_uid,
                resource="vm",
                intent={
                    "provision_generation": generation,
                    "purge_disk": True,
                    "vm_uid": vm_uid or "",
                },
            )
            disposition = completed_cleanup_outcome(cleanup)
            if disposition is not None:
                if disposition == "completed":
                    await _complete_destructive_cleanup(cleanup, "completed")
                return FreedJobVM(disposition)
            outcome = await vm_provisioner.release_vm_captured(
                job_id,
                identity,
                ssh_host=ssh_host,
                ssh_port=ssh_port,
                purge_disk=True,
                **vm_cleanup_kwargs(cleanup),
            )
            if outcome.disposition in {"completed", "identity_superseded"}:
                await _complete_destructive_cleanup(cleanup, outcome.disposition)
            return FreedJobVM(outcome.disposition, outcome)

        async def _archive_workspace() -> list[str]:
            """The archive route. A VM that is still to be saved is no failure:
            no clean-up is open for it, and somebody else tries again."""
            try:
                return list(await _archive_and_cleanup_workspace(job_id))
            except JobVMSaveDue as due:
                logger.info("VM of ended job %s is kept: %s", job_id, due)
                return [*due.actions, VM_SAVE_IS_DUE]

        async def _capture_kubernetes_teardown_detail(
            runtime: Any,
        ) -> dict[str, Any] | None:
            """The exact workspace to release; None when it is kept."""
            if runtime is None:
                captured = (
                    await container_provisioner.capture_terminal_workspace_identity(
                        WorkspaceOwner.job(job_id)
                    )
                )
            else:
                captured = await KeepUnsavedWorkspace(
                    postgres_db, job_id, str(runtime)
                ).capture_identity(container_provisioner)
            if captured is None:
                return None
            return {
                "pod_uid": captured.pod_uid,
                "pvc_uid": captured.pvc_uid,
                "service_uid": captured.service_uid,
                "pod_ip": captured.pod_ip,
                "ssh_host_key_fingerprint": captured.ssh_host_key_fingerprint,
                "ssh_port": captured.ssh_port,
                "snapshot_generation": effect_runner.command_id,
                "snapshot_created_at": datetime.now(timezone.utc).isoformat(),
            }

        async def _release_captured_kubernetes(
            intent: Mapping[str, Any],
        ) -> str:
            pod_uid = intent.get("pod_uid")
            pvc_uid = intent.get("pvc_uid")
            service_uid = intent.get("service_uid")
            pod_ip = intent.get("pod_ip")
            host_key = intent.get("ssh_host_key_fingerprint")
            ssh_port = intent.get("ssh_port")
            snapshot_generation = intent.get("snapshot_generation")
            snapshot_created_at = intent.get("snapshot_created_at")
            if not isinstance(pod_uid, str) or not pod_uid:
                raise RuntimeError("workspace teardown intent has invalid Pod UID")
            if pvc_uid is not None and (not isinstance(pvc_uid, str) or not pvc_uid):
                raise RuntimeError("workspace teardown intent has invalid PVC UID")
            if service_uid is not None and (
                not isinstance(service_uid, str) or not service_uid
            ):
                raise RuntimeError("workspace teardown intent has invalid Service UID")
            if not isinstance(pod_ip, str) or not pod_ip:
                raise RuntimeError("workspace teardown intent has invalid Pod IP")
            if not isinstance(host_key, str) or not host_key:
                raise RuntimeError("workspace teardown intent has invalid SSH host key")
            if isinstance(ssh_port, bool) or not isinstance(ssh_port, int):
                raise RuntimeError("workspace teardown intent has invalid SSH port")
            if (
                snapshot_generation != effect_runner.command_id
                or not isinstance(snapshot_created_at, str)
                or not snapshot_created_at
            ):
                raise RuntimeError(
                    "workspace teardown intent has invalid snapshot identity"
                )
            teardown_identity = WorkspaceTeardownIdentity(
                pod_uid=pod_uid,
                pvc_uid=pvc_uid,
                service_uid=service_uid,
                pod_ip=pod_ip,
                ssh_host_key_fingerprint=host_key,
                ssh_port=ssh_port,
            )
            cleanup = await _admit_destructive_cleanup(
                pvc_uid,
                resource="kubernetes",
                intent={
                    "pod_uid": pod_uid,
                    "service_uid": service_uid or "",
                    "snapshot_generation": str(snapshot_generation),
                },
            )
            replayed = completed_cleanup_outcome(cleanup)
            if replayed is not None:
                return replayed
            current_job = await postgres_db.get_job(job_id)
            unsaved = unsaved_workspace_record((current_job or {}).get("context"))
            if unsaved is not None and unsaved["runtime_incarnation"] == pod_uid:
                # An earlier run of this command kept it and was cut off. The
                # retry pass, or the clean-up after it, has it now.
                await _complete_destructive_cleanup(cleanup, KEPT)
                return KEPT
            files = KeepUnsavedWorkspace(postgres_db, job_id, pod_uid)
            restore_pending = (
                current_job is not None
                and _get_container_context(current_job).get(
                    WORKSPACE_SNAPSHOT_RESTORE_REQUIRED_KEY
                )
                is True
            )
            if restore_pending:
                # The idle snapshot is the last whole copy; this Pod is only partly restored.
                snapshot_kwargs: dict[str, Any] = {
                    "require_snapshot": False,
                    "capture_snapshot": False,
                }
            else:
                snapshot_kwargs = {
                    "require_snapshot": True,
                    "strict_terminal_snapshot": True,
                    "terminal_snapshot_generation": snapshot_generation,
                    "terminal_snapshot_created_at": snapshot_created_at,
                    "on_snapshot_captured": files.saved,
                    "keep_unsaved": files.keep,
                }
                if only_the_archive_has_the_vm(current_job):
                    # Beside the archive of the VM that this Job went on in.
                    snapshot_kwargs["history_only"] = True
            released = await container_provisioner.release_workspace(
                WorkspaceOwner.job(job_id),
                teardown_identity=teardown_identity,
                expected_runtime_incarnation=pod_uid,
                expected_host_key_fingerprint=host_key,
                strict=True,
                exact_absence_timeout_seconds=(
                    _COMPLETION_S36_EXACT_ABSENCE_TIMEOUT_SECONDS
                ),
                **snapshot_kwargs,
            )
            if released:
                await _complete_destructive_cleanup(cleanup, "completed")
                return "completed"
            if files.kept:
                # The command is done with it: the retry pass saves the files
                # later and deletes the workspace. Closed as what happened, so
                # that nothing reads it as a deletion.
                await _complete_destructive_cleanup(cleanup, KEPT)
                return KEPT
            settled = await container_provisioner.replay_terminal_workspace_cleanup(
                WorkspaceOwner.job(job_id), expected_runtime_incarnation=pod_uid
            )
            if settled is not None and settled.settled:
                # The retry pass deleted it between two runs of this command.
                await _complete_destructive_cleanup(cleanup, "completed")
                return "completed"
            disposition = (
                await container_provisioner.classify_workspace_teardown_identity(
                    WorkspaceOwner.job(job_id),
                    teardown_identity,
                )
            )
            if disposition == "identity_superseded":
                await _complete_destructive_cleanup(cleanup, disposition)
            elif disposition == "matched" and await files.runs_on_with_its_volume(
                container_provisioner
            ):
                await _complete_destructive_cleanup(cleanup, KEPT)
                return KEPT
            return disposition

        try:
            if effect_runner is not None:
                authorization = await effect_runner.authorize_workspace_teardown()
                if not authorization.authorized:
                    if authorization.superseded:
                        return {
                            "actions": [],
                            "error": (
                                "jobs status changed before workspace teardown "
                                "authorization"
                            ),
                            "teardown_disposition": "world_state_superseded",
                            "observed_status": authorization.observed_status,
                            "expected_status": authorization.expected_status,
                        }
                    if authorization.operator_hold:
                        return {
                            "actions": [],
                            "error": (
                                "workspace teardown authorization marker conflicts "
                                "with current jobs status"
                            ),
                            "teardown_disposition": "operator_hold",
                            "observed_status": authorization.observed_status,
                            "expected_status": authorization.expected_status,
                        }
                    return {
                        "actions": [],
                        "teardown_disposition": "deferred",
                        "higher_report_seq": authorization.higher_report_seq,
                    }

            # A legacy/default-off S36 callback has no captured VM intent.
            # A newly managed terminal rootdisk still retains its independent
            # disposition after the idle flag is disabled.
            if effect_runner is None and hasattr(postgres_db, "acquire"):
                current_job = await postgres_db.get_job(job_id)
                current_vm = (
                    _get_vm_context(current_job) if current_job is not None else {}
                )
                if isinstance(current_vm, Mapping):
                    from orchestrator.services.vm_idle_lifecycle import (
                        retained_terminal_rootdisk,
                    )

                    if await retained_terminal_rootdisk(
                        postgres_db,
                        job_id=job_id,
                        generation=current_vm.get("provision_generation"),
                        pvc_uid=current_vm.get("rootdisk_pvc_uid"),
                    ):
                        raise RuntimeError(
                            "terminal_retention_unknown: exact rootdisk held"
                        )

            use_uid_fenced_kubernetes_teardown = False
            use_identity_fenced_vm_teardown = False
            unreachable_workspace_kept = False
            teardown_intent: dict[str, Any] | None = None
            if effect_runner is not None:
                teardown_intent = await effect_runner.capture_intent(
                    "workspace_archive_teardown"
                )
                intent_kind = (
                    teardown_intent.get("kind")
                    if isinstance(teardown_intent, Mapping)
                    else None
                )
                use_uid_fenced_kubernetes_teardown = bool(
                    intent_kind in {"kubernetes", "vm_and_kubernetes"}
                )
                use_identity_fenced_vm_teardown = bool(
                    intent_kind in {"vm", "vm_and_kubernetes"}
                )
                teardown_job = await postgres_db.get_job(job_id)
                if (
                    not use_uid_fenced_kubernetes_teardown
                    and not use_identity_fenced_vm_teardown
                    and teardown_job is not None
                ):
                    workspace_context = _get_container_context(teardown_job)
                    vm_context = _get_vm_context(teardown_job)
                    workspace_is_active = bool(workspace_context) and (
                        workspace_context.get("status")
                        not in ("deleted", "deleting", "released", None)
                    )
                    vm_is_active = bool(vm_context) and (
                        vm_context.get("status") not in ("deleted", "deleting")
                    )
                    legacy_backend_is_active = bool(
                        (
                            workspace_is_active
                            and workspace_context.get("provisioner") == "docker"
                        )
                        or (vm_is_active and vm_context.get("provisioner") == "docker")
                    )
                    use_uid_fenced_kubernetes_teardown = (
                        workspace_is_active
                        and workspace_context.get("provisioner") != "docker"
                        and not legacy_backend_is_active
                    )
                    use_identity_fenced_vm_teardown = (
                        vm_is_active
                        and vm_context.get("provisioner") != "docker"
                        and not legacy_backend_is_active
                    )

                    kubernetes_detail = None
                    vm_detail = None
                    if use_uid_fenced_kubernetes_teardown:
                        kubernetes_detail = await _capture_kubernetes_teardown_detail(
                            workspace_context.get(WORKSPACE_RUNTIME_INCARNATION_KEY)
                        )
                        if kubernetes_detail is None:
                            unreachable_workspace_kept = True
                            use_uid_fenced_kubernetes_teardown = False
                    if use_identity_fenced_vm_teardown:
                        captured_vm = await vm_provisioner.capture_vm_teardown_identity(
                            job_id
                        )
                        vm_detail = {
                            "provision_generation": (captured_vm.provision_generation),
                            "vm_uid": captured_vm.vm_uid,
                            "rootdisk_pvc_uid": captured_vm.rootdisk_pvc_uid,
                            "ssh_host": captured_vm.ssh_host,
                            "ssh_port": captured_vm.ssh_port,
                            "ssh_host_key_fingerprint": (
                                captured_vm.ssh_host_key_fingerprint
                            ),
                        }
                    if kubernetes_detail is not None and vm_detail is not None:
                        intent_detail = {
                            "kind": "vm_and_kubernetes",
                            "vm": vm_detail,
                            "kubernetes": kubernetes_detail,
                        }
                    elif vm_detail is not None:
                        intent_detail = {"kind": "vm", **vm_detail}
                    elif kubernetes_detail is not None:
                        intent_detail = {"kind": "kubernetes", **kubernetes_detail}
                    else:
                        intent_detail = None
                    if intent_detail is not None:
                        teardown_intent = await effect_runner.capture_intent(
                            "workspace_archive_teardown",
                            intent_detail,
                        )

            cleanup_actions: list[str] = (
                [KEPT_ACTION] if unreachable_workspace_kept else []
            )
            teardown_dispositions: list[str] = []
            retry_reasons: list[str] = []
            # The old container of an upgraded Job first, the VM last: both
            # archives have the same name, and the later work is in the VM.
            if use_uid_fenced_kubernetes_teardown:
                try:
                    if teardown_intent is None:
                        raise RuntimeError(
                            "workspace teardown intent is missing Kubernetes identity"
                        )
                    kubernetes_intent = (
                        teardown_intent.get("kubernetes")
                        if teardown_intent.get("kind") == "vm_and_kubernetes"
                        else teardown_intent
                    )
                    if not isinstance(kubernetes_intent, Mapping):
                        raise RuntimeError(
                            "workspace teardown intent is missing Kubernetes identity"
                        )
                    kubernetes_disposition = await _release_captured_kubernetes(
                        kubernetes_intent
                    )
                    teardown_dispositions.append(kubernetes_disposition)
                    if kubernetes_disposition == "completed":
                        cleanup_actions.append("k8s workspace released")
                    elif kubernetes_disposition == KEPT:
                        cleanup_actions.append(KEPT_ACTION)
                    elif kubernetes_disposition != "identity_superseded":
                        retry_reasons.append(
                            "captured Kubernetes teardown remains "
                            + kubernetes_disposition
                        )
                except Exception as exc:
                    retry_reasons.append(f"captured Kubernetes teardown failed: {exc}")

            if use_identity_fenced_vm_teardown:
                try:
                    if teardown_intent is None:
                        raise RuntimeError("VM teardown intent is missing identity")
                    vm_intent = (
                        teardown_intent.get("vm")
                        if teardown_intent.get("kind") == "vm_and_kubernetes"
                        else teardown_intent
                    )
                    if not isinstance(vm_intent, Mapping):
                        raise RuntimeError("VM teardown intent is missing identity")
                    freed = await _release_captured_vm(
                        vm_intent,
                        keep_disk=bool(retry_reasons) or KEPT_ACTION in cleanup_actions,
                    )
                    teardown_dispositions.append(freed.disposition)
                    if freed.disposition == "completed":
                        cleanup_actions.append(
                            "vm compute released; rootdisk retained"
                            if freed.disk_kept
                            else "vm released"
                        )
                    elif freed.disposition != "identity_superseded":
                        retry_reasons.append(
                            "captured VM teardown remains " + freed.disposition
                        )
                except JobVMSaveDue as due:
                    # The command is done: a retry would hold the ones after it.
                    logger.info("VM of ended job %s is kept: %s", job_id, due)
                    cleanup_actions.append(VM_SAVE_IS_DUE)
                except Exception as exc:
                    retry_reasons.append(f"captured VM teardown failed: {exc}")

            # A composite must give each captured side one independent chance
            # to converge.  Unknown beats superseded so the exact old
            # counterpart remains recoverable; once both sides are terminal,
            # any proven replacement terminal-supersedes only S36.
            if retry_reasons:
                raise RuntimeError("; ".join(retry_reasons))
            if "identity_superseded" in teardown_dispositions:
                return {
                    "actions": cleanup_actions,
                    "teardown_disposition": "identity_superseded",
                }

            if not (
                use_identity_fenced_vm_teardown
                or use_uid_fenced_kubernetes_teardown
                or unreachable_workspace_kept
            ):
                from orchestrator.services.vm_legacy_completion_cleanup import (
                    borrows_its_workspace,
                    has_vm_record,
                    is_over,
                    routes_terminal_vm_to_archive,
                )

                legacy_job = (
                    await postgres_db.get_job(job_id) if effect_runner is None else None
                )
                if has_vm_record(legacy_job):
                    # The archive route admits the exact clean-up of the VM. A
                    # broad claim of the owner would refuse it, for good.
                    if not (
                        borrows_its_workspace(legacy_job)
                        or routes_terminal_vm_to_archive(legacy_job)
                    ):
                        raise RuntimeError(
                            "the VM of a child job is freed by the next clean-up "
                            "pass, in a few minutes"
                            if is_over(legacy_job)
                            else "the VM of the job is still in use"
                        )
                    cleanup_actions = await _archive_workspace()
                    return {
                        "actions": list(cleanup_actions),
                        "teardown_disposition": _disposition(cleanup_actions),
                    }
                cleanup = await _admit_destructive_cleanup(
                    None,
                    resource="legacy_workspace",
                    intent={"purge_workspace": True},
                )
                replayed = completed_cleanup_outcome(cleanup)
                # A command's admission, and the one a cancelled job's replay
                # selected, belong to one end of the job. Without a command
                # there is one admission per job: closed by an earlier end, it
                # says nothing about the workspace the job has now. The archive
                # releases what it finds there, and nothing the second time.
                one_end = (
                    effect_runner is not None or cancelled_container_replay is not None
                )
                if one_end and (replayed or "").startswith("superseded_before_issue:"):
                    # The clean-up of a VM took this claim over, and that VM is
                    # not the Job's any more.
                    raise RuntimeError("legacy VM cleanup supersession changed")
                if replayed in (None, KEPT) or not one_end:
                    cleanup_actions = await _archive_workspace()
                if replayed is None:
                    await _complete_destructive_cleanup(
                        cleanup, _disposition(cleanup_actions)
                    )
        except Exception as exc:
            logger.warning(
                "Workspace cleanup failed for job %s (non-blocking): %s",
                job_id,
                exc,
            )
            return {
                "actions": [f"workspace cleanup failed: {exc}"],
                "error": str(exc),
                "teardown_disposition": "retry_pending",
            }
        return {
            "actions": list(cleanup_actions),
            "teardown_disposition": _disposition(cleanup_actions),
        }

    output = await run_completion_effect(
        effect_runner,
        "workspace_archive_teardown",
        "workspace_teardown",
        _archive_and_teardown_workspace,
        retry_if=lambda output: bool(output.get("error")),
        supersede_if=lambda output: (
            output.get("teardown_disposition") == "identity_superseded"
        ),
        effect_timeout_seconds=890.0,
        command_lease_seconds=900.0,
    )
    if output.get("teardown_disposition") == "world_state_superseded":
        # The retryable output above deliberately keeps S36 pending. Raising
        # after the runner has persisted it lets the finalizer supersede the
        # whole command without ever treating teardown as complete.
        from orchestrator.services.completion_finalizer import (
            CompletionDispositionSuperseded,
        )

        raise CompletionDispositionSuperseded(
            observed_status=str(output.get("observed_status") or "unknown"),
            expected_statuses=(str(output.get("expected_status") or ""),),
            reason="workspace_teardown_status_superseded",
        )
    return output


async def replay_cancelled_container_completion_teardown(
    replay: CancelledContainerCompletionReplay,
    *,
    dependencies: CompletionEffectDependencies,
) -> bool:
    """Replay only the selected S36, then verify its durable exact outcome."""
    if not isinstance(replay, CancelledContainerCompletionReplay):
        return False
    result = await run_completion_workspace_teardown(
        str(replay.job_id),
        None,
        dependencies=dependencies,
        cancelled_container_replay=replay,
    )
    if result.get("teardown_disposition") != "completed":
        return False
    permit = (
        await dependencies.recovery_store.acquire_cancelled_container_completion_replay(
            replay
        )
    )
    return bool(
        permit.allowed
        and permit.admission_id == replay.admission_id
        and completed_cleanup_outcome(permit) == "completed"
    )


__all__ = [
    "CompletionEffectDependencies",
    "completion_effect_dedup_key",
    "run_completion_effect",
    "run_completion_workspace_teardown",
    "replay_cancelled_container_completion_teardown",
]
