"""Receipt shape for initial VM End; database settlement is separate authority."""

from collections.abc import Mapping
from uuid import UUID


def initial_vm_creation_retirement_source(context):
    """Recognize the captured source shape, never infer that it has settled.

    Database receipt publication and final End independently require positive
    source/disposition settlement under the current retirement token.
    """
    if not isinstance(context, Mapping) or (
        context.get("workspace_backend") != "vm"
        or context.get("vm") is not None
        or context.get("workspace_binding") not in (None, {})
    ):
        return None
    workspace = context.get("workspace_container")
    if workspace is not None and (
        not isinstance(workspace, Mapping)
        or set(workspace) - {"repo_name", "git_remote_url"}
    ):
        return None
    source = context.get("vm_creation_source")
    if not isinstance(source, Mapping):
        return None
    try:
        for key in ("request_id", "provision_generation", "thread_runtime_generation"):
            if str(UUID(source[key])) != source[key]:
                return None
    except (KeyError, TypeError, ValueError, AttributeError):
        return None
    captured = source.get("captured_vm")
    if not isinstance(captured, Mapping) or (
        captured.get("creation_request_id") != source["request_id"]
        or captured.get("provision_generation") != source["provision_generation"]
        or captured.get("vm_uid") is not None
        or captured.get("rootdisk") == "kept"
        or captured.get("idle_wake_operation_id") is not None
        or captured.get("idle_predecessor_pvc_uid") is not None
    ):
        return None
    return source


#: In the record of a VM that is being made: the record of the last VM before
#: it, whose own fields it clears. Once the creation is proven to have failed,
#: this record is put back (``vm_thread_legacy_absence``).
REPLACED_VM_KEY = "replaced_vm"

#: A creation reserves the disk that it takes over or makes anew, until its VM
#: is there. After a creation that failed nobody ends that, and it would refuse
#: every later creation and clean-up.
CREATION_SOURCES = frozenset(
    {"controller_rootdisk_adopt", "controller_failed_dv_recreate"}
)

#: How a creation that is proven to have failed gives up the disk it reserved.
#: The VM controller then drops its own note of the reservation.
RESERVATION_ABANDONED = "abandoned"

#: The answer to the VM controller for a reservation that the database does not
#: have: it was restored, and the note of the controller is younger.
RESERVATION_UNKNOWN = "cleanup_reservation_unknown"

# Any of these names a VM, a retained disk or a durable creation source, so a
# marker carrying one is never the bare legacy leftover recognized below.
_LEGACY_FAILED_VM_AUTHORITY_FIELDS = (
    "vm_uid",
    "_runtime_incarnation",
    "rootdisk_pvc_uid",
    "identity_provision_generation",
    "ssh_host",
    "ssh_port",
    "creation_request_id",
    "workspace_storage",
    "idle_wake_operation_id",
    "idle_wake_request_id",
    "idle_predecessor_pvc_uid",
    "_canvas_workspace_generation",
)

#: Without any of these a record names neither a VM nor a creation.
VM_AUTHORITY_FIELDS = (
    "provision_generation",
    "vm_name",
    *_LEGACY_FAILED_VM_AUTHORITY_FIELDS,
)

#: A creation that nobody finished, if its record names no VM. Without a status
#: it was begun; ``provisioning`` is written just before the request is sent, and
#: ``ssh_unreachable`` when the controller then knows no VM. All three also stand
#: for one that still goes on: whoever decides on them waits first.
UNFINISHED_CREATION = frozenset({None, "provisioning", "ssh_unreachable"})


def failed_vm_generation(vm) -> str | None:
    """Return the generation of a VM creation that failed without a trace.

    ``legacy_failed_vm_generation`` says how such a marker comes about. This one
    also knows a creation that failed for a Session with an earlier VM, whose
    disk was kept, and one that was never finished (``UNFINISHED_CREATION``). A
    record at rest (``deleted``, and its disk kept) is not one: the next VM starts
    on that disk.
    """
    if not isinstance(vm, Mapping) or vm.get("status") not in UNFINISHED_CREATION | {
        "failed",
        "deleted",
        "retiring_process_zero",
    }:
        return None
    if (
        vm.get("identity_authenticated") is True
        or any(
            vm.get(field) is not None for field in _LEGACY_FAILED_VM_AUTHORITY_FIELDS
        )
        or (
            vm.get("status") == "deleted"
            and vm.get("rootdisk") == "kept"
            and vm.get(REPLACED_VM_KEY) is None
        )
    ):
        return None
    generation = vm.get("provision_generation")
    try:
        canonical = str(UUID(str(generation)))
    except (TypeError, ValueError):
        return None
    return canonical if canonical == generation else None


def is_durable_creation(vm) -> bool:
    """Whether the creation of this VM has records of its own. They decide on it."""
    return (
        vm.get("creation_preflight") is not None
        or vm.get("creation_request") is not None
    )


def vm_was_only_wanted(vm) -> bool:
    """Whether this record says that a VM is to be made, and none was ever begun.

    So it is after an upgrade from a container, until the dispatcher asks for the
    VM; ``failed`` when it gave up before that. There is nothing to stop, and
    PostgreSQL never lets such a record go. ``ONLY_WANTED_VM_SQL`` is the same.
    """
    return (
        isinstance(vm, Mapping)
        and vm.get("requested") is True
        and vm.get("status") in (None, "failed")
        and not any(key in vm for key in VM_AUTHORITY_FIELDS)
    )


#: ``vm_was_only_wanted`` for the ``context`` of a Job.
ONLY_WANTED_VM_SQL = (
    "(context #> '{vm,requested}'='true'::jsonb "
    "AND COALESCE(context #>> '{vm,status}','failed')='failed' "
    f"AND NOT context->'vm' ?| ARRAY[{','.join(map(repr, VM_AUTHORITY_FIELDS))}])"
)


def legacy_failed_vm_generation(vm) -> str | None:
    """Return the generation of a VM marker the legacy create path left behind.

    Without durable creation (``VM_CREATION_RETRY_ENABLED`` off, or NATS mode)
    a failed dispatch or an expired preparation leaves ``status: failed`` with
    a provision generation and nothing else: no creation request, no admitted
    VM identity. A later delete of that generation turns it ``deleted``.
    Retirement cannot settle such a marker, so it must first be proven to have
    nothing behind it; that proof first claims the generation
    (``retiring_process_zero``). Recognizing the shape grants nothing itself.
    A marker that names an earlier VM or a kept disk is not such a leftover.
    """
    if not isinstance(vm, Mapping) or (
        vm.get("rootdisk") == "kept" or vm.get(REPLACED_VM_KEY) is not None
    ):
        return None
    return failed_vm_generation(vm)


def disk_without_a_vm(vm) -> bool:
    """Whether a Session's record says that there is a disk, and no VM.

    So it is once a creation is proven to have failed, if its record names no VM
    before it: an older version wrote it, or nobody knows whose the disk is. The
    disk is the only thing left that an End keeps and a Delete takes.
    """
    if (
        not isinstance(vm, Mapping)
        or (vm.get("status"), vm.get("rootdisk")) != ("deleted", "kept")
        or vm.get("vm_uid") is not None
        or vm.get("identity_authenticated") is True
        or vm.get("creation_request_id") is not None
    ):
        return False
    try:
        UUID(str(vm.get("provision_generation")))
        UUID(str(vm.get("rootdisk_pvc_uid")))
    except ValueError:
        return False
    return True


def pre_registration_vm_agent_zero_source(context):
    """Recognize a never-issued VM life with only its published Agent Pod.

    A captured Agent workspace claim is the Pod's retained PVC, not VM compute
    authority. The database independently joins that claim to its durable row
    and published Pod intent before accepting a local-zero receipt.
    """

    if not isinstance(context, Mapping) or (
        context.get("workspace_backend") != "vm"
        or context.get("entry_status") != "created"
        or context.get("runtime_authority_exposed") is not True
        or context.get("vm") is not None
        or context.get("vm_creation_source") is not None
        or context.get("agent_id") is not None
        or context.get("control_admission_agent_id") is not None
        or context.get("runtime_attach_token") is not None
        or context.get("agent") not in (None, {})
        or context.get("agent_pod_provision_intent") not in (None, {})
        or context.get("workspace_binding") not in (None, {})
        or context.get("workspace_provision_intent") not in (None, {})
    ):
        return False
    workspace = context.get("workspace_container")
    pod = context.get("agent_pod")
    if (
        (
            workspace is not None
            and (
                not isinstance(workspace, Mapping)
                or set(workspace) - {"repo_name", "git_remote_url"}
            )
        )
        or not isinstance(pod, Mapping)
        or not pod.get("pod_name")
        or not pod.get("pod_uid")
    ):
        return False
    claim = context.get("agent_workspace_claim")
    if claim in (None, {}):
        return True
    if not isinstance(claim, Mapping):
        return False
    try:
        for field in (
            "claim_id",
            "thread_id",
            "created_runtime_generation",
            "create_attempt",
        ):
            if str(UUID(str(claim[field]))) != claim[field]:
                return False
    except (KeyError, TypeError, ValueError, AttributeError):
        return False
    return bool(
        claim.get("status") == "ready"
        and claim.get("provisioner") in {"agent", "persistent"}
        and claim.get("thread_id") == context.get("thread_id")
        and claim.get("namespace") == pod.get("namespace")
        and pod.get("runtime_generation") == context.get("generation")
        and claim.get("protection_protocol")
        == pod.get("protection_protocol")
        == "finalizer_v1"
        and bool(claim.get("pvc_name"))
        and bool(claim.get("pvc_uid"))
    )


def bound_vm_without_source(context) -> bool:
    """Recognize one created, bound VM life with only an exact Agent Pod.

    This frozen shape is necessary but never sufficient to grant process zero:
    the database separately joins the current reciprocal actor and Pod to its
    durable protection source and rejects every VM or admission obligation.
    """

    if not isinstance(context, Mapping) or (
        type(context.get("version")) is not int
        or context.get("version") != 1
        or context.get("workspace_backend") != "vm"
        or context.get("entry_status") != "created"
        or context.get("settle_status") != "ended"
        or context.get("runtime_authority_exposed") is not True
        or context.get("vm") is not None
        or context.get("vm_creation_source") is not None
        or context.get("workspace_binding") not in (None, {})
        or context.get("workspace_provision_intent") not in (None, {})
        or context.get("agent_pod_provision_intent") not in (None, {})
        or context.get("protected_ro") not in (None, {})
        or context.get("protected_cloud") not in (None, False)
        or context.get("protected_cloud_state") not in (None, "off")
        or context.get("retained_soft_workspace") is not None
    ):
        return False
    workspace = context.get("workspace_container")
    if workspace is not None and (
        not isinstance(workspace, Mapping)
        or set(workspace) - {"repo_name", "git_remote_url"}
    ):
        return False
    try:
        thread_id = str(UUID(context["thread_id"]))
        generation = str(UUID(context["generation"]))
        agent_id = str(UUID(context["agent_id"]))
        attach_token = str(UUID(context["runtime_attach_token"]))
    except (KeyError, TypeError, ValueError, AttributeError):
        return False
    if (
        thread_id != context["thread_id"]
        or generation != context["generation"]
        or agent_id != context["agent_id"]
        or attach_token != context["runtime_attach_token"]
        or context.get("control_admission_agent_id") not in (agent_id, None)
    ):
        return False
    agent = context.get("agent")
    pod = context.get("agent_pod")
    if not isinstance(agent, Mapping) or not isinstance(pod, Mapping):
        return False
    if not (
        agent.get("id") == agent_id
        and agent.get("thread_id") == thread_id
        and isinstance(agent.get("hostname"), str)
        and bool(agent["hostname"])
        and isinstance(agent.get("pod_uid"), str)
        and bool(agent["pod_uid"])
        and pod.get("pod_name") == agent["hostname"]
        and pod.get("pod_uid") == agent["pod_uid"]
        and isinstance(pod.get("namespace"), str)
        and bool(pod["namespace"])
        and pod.get("runtime_generation") == generation
        and pod.get("protection_protocol") == "finalizer_v1"
    ):
        return False
    claim = context.get("agent_workspace_claim")
    if claim not in (None, {}):
        if not isinstance(claim, Mapping):
            return False
        try:
            for field in (
                "claim_id",
                "thread_id",
                "created_runtime_generation",
                "create_attempt",
            ):
                if str(UUID(str(claim[field]))) != claim[field]:
                    return False
        except (KeyError, TypeError, ValueError, AttributeError):
            return False
        if not (
            claim.get("status") == "ready"
            and claim.get("provisioner") in {"agent", "persistent"}
            and claim.get("thread_id") == thread_id
            and claim.get("created_runtime_generation") == generation
            and claim.get("namespace") == pod["namespace"]
            and claim.get("protection_protocol") == "finalizer_v1"
            and bool(claim.get("pvc_name"))
            and bool(claim.get("pvc_uid"))
        ):
            return False
    route = context.get("route")
    if route not in (None, {}):
        if not isinstance(route, Mapping) or (
            route.get("owner_pod_uid") != pod["pod_uid"]
            or route.get("namespace") != pod["namespace"]
        ):
            return False
    return True
