"""One-shot Kubernetes effects under the existing durable creation admission.

Observer expiry is never permission to repeat an issued API request. All methods
release database transactions before controller I/O; unknown results stay held.
"""

import asyncio
from contextvars import ContextVar
from copy import deepcopy
from functools import wraps
import json
import logging
from uuid import UUID, uuid4, uuid5

from kubernetes.client import ApiClient
from kubernetes.client.exceptions import ApiException

from shared.vm_creation_retry import (
    DISK_REFUSALS,
    canonical_request_digest,
)
from shared.vm_creation_unused_grant import (
    NOT_ATTEMPTED_REASONS,
    RETRYABLE_NOT_ATTEMPTED_REASON,
)
from shared.vm_disk_unusable import DISK_UNUSABLE
from shared.vm_creation_issuance import (
    canonical_configuration_digest,
    CREATION_INTENT_ANNOTATION,
    CREATION_SIGNATURE_ANNOTATION,
    EFFECT_NONCE_ANNOTATION,
    REQUEST_ANNOTATION,
    seal_creation_carrier,
    verify_creation_carrier,
    public_effect_observation,
)
from shared.vm_workspace_storage import storage_name, storage_labels
from vm_controller.creation_configuration import resolve_creation_configuration


def _resolved_configuration_matches_frozen(resolved, row):
    frozen = row.get("controller_configuration")
    if not isinstance(frozen, dict):
        return False
    try:
        if (
            canonical_configuration_digest(frozen)
            != row["controller_configuration_digest"]
        ):
            return False
        current = resolved["controller_configuration"]
        # Only legacy snapshots made before the authenticated floor existed
        # may compare against this exact one-field projection. Source, template,
        # policy and every other configuration input remain bound by the digest.
        if "disk_size_floor" not in frozen:
            current = {
                key: value for key, value in current.items() if key != "disk_size_floor"
            }
        return (
            current == frozen
            and canonical_configuration_digest(current)
            == row["controller_configuration_digest"]
        )
    except (KeyError, TypeError, ValueError):
        return False


class CreationUnproven(ValueError):
    pass


_SAFE_CREATION_REASON_CODES = frozenset(
    {
        "creation_carrier_missing",
        "creation_carrier_deleting",
        "creation_carrier_changed",
        "retained_disk_changed",
        DISK_UNUSABLE,
        "workspace_recovery_held",
        "workspace_attachment_unproven",
        "creation_observed_object_missing",
        "creation_observed_object_changed",
        "creation_headscale_unavailable",
        "creation_rootdisk_template_unproven",
        "creation_secret_unproven",
        "creation_object_name_changed",
        "creation_existing_vm_unproven",
        "creation_protocol_unproven",
        "creation_request_changed",
        "creation_source_not_active",
        "creation_configuration_changed",
        "creation_existing_disk_unproven",
        "creation_rootdisk_source_unproven",
        "creation_network_profile_unproven",
        "resource_reservation_unproven",
        "resource_reservation_changed",
        "resource_node_changed",
        "resource_inventory_unavailable",
    }
)

# A ContextVar belongs to one run() invocation, including across awaited calls.
# Only these literal labels may reach the log; request or exception data cannot
# become a stage. In particular, concurrent retries share an actuator instance.
_CREATION_DIAGNOSTIC_STAGE = ContextVar("creation_diagnostic_stage", default="unknown")
_CREATION_INVOCATION_ID = ContextVar("creation_invocation_id", default=None)
_SAFE_CREATION_STAGES = frozenset(
    {
        "protocol",
        "inspect",
        "carrier_read",
        "lost_volume",
        "prior_effects",
        "source_release",
        "effect_observation",
        "effect_settle",
        "prepublish_absence",
        "configuration",
        "capacity",
        "stage_plan",
        "disk_pre_authorize",
        "authorize",
        "resource_node",
        "source_prepare",
        "attachment_prepare",
        "effect_values",
    }
    | {
        f"{kind}_{stage}"
        for kind in ("rootdisk", "cloud_init", "workspace_attach", "vm")
        for stage in (
            "carrier_publish",
            "postpublish_previous",
            "postpublish_disk",
            "postpublish_absence",
            "attachment_validate",
            "render_body",
            "source_validate",
            "final_manifest",
            "begin_effect",
            "grant_carrier_read",
            "grant_previous",
            "grant_disk",
            "grant_absence",
            "grant_source_validate",
            "api_create",
        )
    }
)
_SAFE_CREATION_LOCATIONS = {
    "vm_controller.creation_actuation": (
        "creation_actuation",
        frozenset(
            {
                "_run",
                "run",
                "publish",
                "exact_previous",
                "disk",
                "observation",
                "require_vm_absent",
                "body",
                "values",
                "create_object",
                "read",
            }
        ),
    ),
    "vm_controller.creation_configuration": (
        "creation_configuration",
        frozenset({"resolve_creation_configuration"}),
    ),
    "shared.vm_resource_effect_node": (
        "resource_effect_node",
        frozenset({"fresh_resource_effect_node", "validate_resource_effect_node"}),
    ),
    "vm_controller.creation_sources": (
        "creation_sources",
        frozenset({"prepare", "validate", "release_completed", "source_manager"}),
    ),
    "vm_controller.creation_attachment": (
        "creation_attachment",
        frozenset({"prepare", "validate", "create"}),
    ),
    "vm_controller.controller": (
        "controller",
        frozenset({"render_template"}),
    ),
    "shared.vm_creation_issuance": (
        "vm_creation_issuance",
        frozenset(
            {
                "validate_rootdisk_source",
                "_validate_prepared_source",
                "verify_creation_carrier",
                "public_effect_observation",
            }
        ),
    ),
    "shared.vm_creation_lineage": (
        "vm_creation_lineage",
        frozenset({"disk_owner"}),
    ),
    "shared.vm_resource_manifest": (
        "vm_resource_manifest",
        frozenset(
            {
                "validate_final_vm_manifest",
                "validate_final_rootdisk_manifest",
                "_contract",
                "_metadata",
                "_stamp",
            }
        ),
    ),
}


def _mark_creation_stage(stage):
    _CREATION_DIAGNOSTIC_STAGE.set(
        stage if stage in _SAFE_CREATION_STAGES else "unknown"
    )


def _needs_another_step(latest):
    """Whether the creation goes on with a new effect after its latest one.

    One that was sent is only observed, and a VM that is there is the last one.
    """
    if latest is None or latest["state"] == "rejected":
        return True
    return (
        latest["state"] == "observed"
        and latest["carrier_intent"]["effect_kind"] != "vm"
    )


def _effect_stage(kind, stage):
    _mark_creation_stage(
        f"{kind}_{stage}"
        if kind in {"rootdisk", "cloud_init", "workspace_attach", "vm"}
        else "unknown"
    )


def _creation_exception_family(exc):
    if type(exc) is CreationUnproven:
        return "creation_unproven"
    if isinstance(exc, KeyError):
        return "key_error"
    if isinstance(exc, TypeError):
        return "type_error"
    if isinstance(exc, ValueError):
        return "value_error"
    return "unknown"


def _creation_exception_location(exc):
    """Use only allowlisted in-image code names and a bounded line number."""
    location = "unknown"
    traceback = exc.__traceback__
    while traceback is not None:
        code = traceback.tb_frame.f_code
        allowed = _SAFE_CREATION_LOCATIONS.get(
            traceback.tb_frame.f_globals.get("__name__")
        )
        if (
            allowed is not None
            and code.co_name in allowed[1]
            and type(traceback.tb_lineno) is int
            and 1 <= traceback.tb_lineno <= 2000
        ):
            location = f"{allowed[0]}.{code.co_name}:{traceback.tb_lineno}"
        traceback = traceback.tb_next
    return location


def _marker_uuid(value):
    try:
        return value if type(value) is str and str(UUID(value)) == value else None
    except (TypeError, ValueError, AttributeError):
        return None


def _creation_marker(phase, path, **fields):
    """Log only bounded identifiers; diagnostics cannot affect reconciliation."""
    try:
        invocation_id = _CREATION_INVOCATION_ID.get()
        if invocation_id is None:
            return
        row = {"phase": phase, "path": path, "invocation_id": invocation_id, **fields}
        logging.getLogger(__name__).info(
            "VM creation reconcile marker %s",
            json.dumps(row, sort_keys=True, separators=(",", ":")),
        )
    except Exception:
        pass


def _creation_scope_marker(path, row):
    job_id = _marker_uuid(row.get("job_id"))
    request_id = _marker_uuid(row.get("request_id"))
    generation = _marker_uuid(row.get("provision_generation"))
    if job_id and request_id and generation:
        _creation_marker(
            "scope",
            path,
            job_id=job_id,
            request_id=request_id,
            provision_generation=generation,
            logical_vm_name="agent-vm-" + job_id,
        )


def _creation_vm_effect_marker(path, latest):
    if type(latest) is not dict or type(latest.get("carrier_intent")) is not dict:
        return False
    intent = latest["carrier_intent"]
    nonce = _marker_uuid(intent.get("effect_nonce"))
    if intent.get("effect_kind") != "vm" or nonce is None:
        return False
    _creation_marker("effect", path, effect_kind="vm", effect_nonce=nonce)
    return True


def _creation_invocation(path):
    def decorate(fn):
        @wraps(fn)
        async def tracked(*args, **kwargs):
            try:
                invocation_id = str(uuid4())
            except Exception:
                return await fn(*args, **kwargs)
            token = _CREATION_INVOCATION_ID.set(invocation_id)
            _creation_marker("entry", path)
            try:
                result = await fn(*args, **kwargs)
            except BaseException as exc:
                family = (
                    "cancelled"
                    if isinstance(exc, asyncio.CancelledError)
                    else _creation_exception_family(exc)
                )
                _creation_marker(
                    "complete", path, outcome="raised", exception_family=family
                )
                raise
            else:
                outcome = (
                    result.get("status")
                    if path == "create" and type(result) is dict
                    else "returned"
                )
                if outcome not in {
                    "created",
                    "creation_pending",
                    "creation_attention",
                    "returned",
                }:
                    outcome = "unknown"
                fields = {"outcome": outcome}
                if outcome == "created":
                    vm_uid = _marker_uuid(result.get("vm_uid"))
                    if vm_uid:
                        fields["vm_uid"] = vm_uid
                _creation_marker("complete", path, **fields)
                return result
            finally:
                _CREATION_INVOCATION_ID.reset(token)

        return tracked

    return decorate


def document(value):
    return (
        deepcopy(value)
        if isinstance(value, dict)
        else ApiClient().sanitize_for_serialization(value)
    )


def carrier_record(lease, *, secret):
    """Inventory adapter only; source-specific authority never uses legacy resume."""
    lease = document(lease)
    values = verify_creation_carrier(lease, secret=secret)
    return {
        **values,
        "owner_kind": values.get("owner_kind", "job"),
        "owner_id": values["job_id"],
        "name": values["object_name"],
        "carrier_name": lease["metadata"]["name"],
        "carrier_uid": lease["metadata"]["uid"],
        "carrier_sealed": True,
        "creation_lease": lease,
    }


class CreationActuator:
    def __init__(self, controller):
        from vm_controller import controller as settings

        self.controller = controller
        self.settings = settings
        self.namespace = settings.VM_NAMESPACE
        self.secret = settings.LIFECYCLE_HMAC_SECRET

    async def authority(self, method, **payload):
        return await self.controller._workspace_cleanup_authority_request(
            "/api/internal/vm-creation-retries/" + method,
            payload,
            operation="creation_retry_" + method.replace("-", "_"),
        )

    async def read(self, kind, name):
        ctrl = self.controller
        kwargs = {"namespace": self.namespace, "name": name}
        if kind in ("rootdisk", "vm"):
            method = ctrl.k8s_client.get_namespaced_custom_object
            kwargs.update(
                group="cdi.kubevirt.io" if kind == "rootdisk" else "kubevirt.io",
                version="v1beta1" if kind == "rootdisk" else "v1",
                plural="datavolumes" if kind == "rootdisk" else "virtualmachines",
            )
        else:
            method = {
                "pvc": ctrl.core_api.read_namespaced_persistent_volume_claim,
                "cloud_init": ctrl.core_api.read_namespaced_secret,
                "lease": ctrl.coordination_api.read_namespaced_lease,
            }[kind]
        try:
            return document(await asyncio.to_thread(method, **kwargs))
        except ApiException as exc:
            if exc.status == 404:
                return None
            raise

    def seal(self, values, lease):
        meta = lease["metadata"]
        return seal_creation_carrier(
            values,
            namespace=self.namespace,
            uid=meta["uid"],
            resource_version=meta["resourceVersion"],
            secret=self.secret,
        )

    async def publish(self, values, prior=None):
        """Create/seal or advance one exact Lease UID with resourceVersion CAS."""
        name = "srw-cleanup-" + UUID(values["admission_id"]).hex
        lease = await self.read("lease", name)
        if lease is None:
            if prior is not None:
                raise CreationUnproven("creation_carrier_missing")
            body = {
                "apiVersion": "coordination.k8s.io/v1",
                "kind": "Lease",
                "metadata": {
                    "name": name,
                    "namespace": self.namespace,
                    "labels": {"srw.io/vm-workspace-cleanup-carrier": "true"},
                    "annotations": {
                        CREATION_INTENT_ANNOTATION: json.dumps(
                            values, sort_keys=True, separators=(",", ":")
                        )
                    },
                },
                "spec": {"holderIdentity": values["admission_id"]},
            }
            try:
                lease = document(
                    await asyncio.to_thread(
                        self.controller.coordination_api.create_namespaced_lease,
                        namespace=self.namespace,
                        body=body,
                    )
                )
            except Exception:
                lease = await self.read("lease", name)
                if lease is None:
                    raise
        metadata = lease["metadata"]
        if metadata.get("deletionTimestamp") is not None:
            raise CreationUnproven("creation_carrier_deleting")
        annotations = metadata.get("annotations") or {}
        if annotations.get(CREATION_SIGNATURE_ANNOTATION):
            current = verify_creation_carrier(lease, secret=self.secret)
            if current == values:
                return lease
            if current != prior:
                raise CreationUnproven("creation_carrier_changed")
        else:
            current = json.loads(annotations.get(CREATION_INTENT_ANNOTATION, "null"))
            # Concurrent first publishers use one deterministic stage nonce.
            if (
                current != values
                or lease.get("spec", {}).get("holderIdentity") != values["admission_id"]
            ):
                raise CreationUnproven("creation_carrier_changed")
        body = self.seal(values, lease)
        try:
            result = document(
                await asyncio.to_thread(
                    self.controller.coordination_api.replace_namespaced_lease,
                    name=name,
                    namespace=self.namespace,
                    body=body,
                )
            )
        except Exception:
            result = await self.read("lease", name)
            if result is None:
                raise
        if (
            verify_creation_carrier(result, secret=self.secret) != values
            or result["metadata"]["uid"] != metadata["uid"]
        ):
            raise CreationUnproven("creation_carrier_changed")
        return result

    @staticmethod
    def disk_name(row):
        binding = row["request"].get("workspace_storage")
        return (
            storage_name(binding)
            if binding
            else "agent-vm-" + row["job_id"] + "-rootdisk"
        )

    async def refuse_lost_volume(self, row):
        """No VM starts on a disk whose volume is gone; an operator may bring it back.

        Before anything else of a step is looked at. ``disk()`` asks the same
        again, up to the moment when the step is written.
        """
        from vm_controller.controller import _rootdisk_is_lost

        pvc = await self.read("pvc", self.disk_name(row))
        if _rootdisk_is_lost(pvc) and row["expected_pvc_uid"] in (
            None,
            pvc["metadata"]["uid"],
        ):
            raise CreationUnproven(DISK_UNUSABLE)

    async def disk(self, row, *, expected=None, require_attachment=True):
        """The disk of this creation, if it is still the right one.

        ``expected``: the disk is only looked at, and was recorded as this one if
        it says so. Without it something is about to be written, and the volume
        must be there.
        """
        from vm_controller.controller import _rootdisk_is_lost

        request = row["request"]
        binding = request.get("workspace_storage")
        from shared.vm_creation_lineage import disk_owner

        owner = disk_owner(request)
        name = self.disk_name(row)
        dv, pvc = await self.read("rootdisk", name), await self.read("pvc", name)
        for obj in (dv, pvc):
            if obj is None:
                continue
            metadata = obj.get("metadata", {})
            if (
                metadata.get("name") != name
                or metadata.get("namespace") != self.namespace
                or str(UUID(metadata.get("uid", ""))) != metadata.get("uid")
            ):
                raise CreationUnproven("retained_disk_changed")
        lost = pvc is not None and _rootdisk_is_lost(pvc)
        failed = dv is not None and dv.get("status", {}).get("phase") == "Failed"
        if dv is not None:
            meta = dv.get("metadata", {})
            labels = meta.get("labels", {})
            if (
                meta.get("deletionTimestamp")
                or failed
                and not lost
                or labels.get("srw.io/owner-kind") != row.get("owner_kind", "job")
                or labels.get("srw.io/owner-id") != owner
            ):
                raise CreationUnproven("retained_disk_changed")
        expected_pvc = (expected or {}).get("pvc_uid") or row["expected_pvc_uid"]
        if expected_pvc:
            if dv is None or pvc is None or pvc["metadata"]["uid"] != expected_pvc:
                raise CreationUnproven("retained_disk_changed")
            if expected and dv["metadata"]["uid"] != expected["uid"]:
                raise CreationUnproven("retained_disk_changed")
        if pvc is not None:
            meta = pvc.get("metadata", {})
            labels = meta.get("labels", {})
            if (
                meta.get("deletionTimestamp")
                or labels.get("srw.io/owner-kind") != row.get("owner_kind", "job")
                or labels.get("srw.io/owner-id") != owner
            ):
                raise CreationUnproven("retained_disk_changed")
            if dv is None or not any(
                ref.get("kind") == "DataVolume"
                and ref.get("uid") == dv["metadata"]["uid"]
                for ref in meta.get("ownerReferences", [])
            ):
                raise CreationUnproven("retained_disk_changed")
            # CDI makes the DataVolume of a clone ``Failed`` when its volume is
            # gone. A cancel makes no VM and needs no volume.
            if (
                lost
                and row["state"] != "cancel_requested"
                and (failed or expected is None)
            ):
                raise CreationUnproven(DISK_UNUSABLE)
            if self.controller._pvc_is_recovery_pinned(
                await self.controller._active_recovery_pins(), meta["uid"]
            ):
                raise CreationUnproven("workspace_recovery_held")
        if binding and any(
            obj["metadata"].get("labels", {}).get("srw.io/workspace-instance")
            != binding["uid"]
            for obj in (dv, pvc)
            if obj is not None
        ):
            raise CreationUnproven("workspace_attachment_unproven")
        if binding and require_attachment:
            from shared.vm_workspace_storage import (
                WORKSPACE_LABEL,
                GENERATION_LABEL,
                EXECUTION_LABEL,
            )

            lease = await self.read("lease", name)
            labels = (lease or {}).get("metadata", {}).get("labels", {})
            annotations = (lease or {}).get("metadata", {}).get("annotations", {})
            if (
                not lease
                or lease["metadata"].get("deletionTimestamp")
                or labels.get(WORKSPACE_LABEL) != binding["uid"]
                or labels.get(GENERATION_LABEL) != str(binding["generation"])
                or labels.get(EXECUTION_LABEL) != row["job_id"]
                or annotations.get("srw.io/released") == "true"
                or annotations.get("srw.io/detached") == "true"
            ):
                raise CreationUnproven("workspace_attachment_unproven")
        return name, dv, pvc

    async def observation(self, row, effect, lease):
        values = effect["carrier_intent"]
        kind = values["effect_kind"]
        if kind == "workspace_attach":
            obj = await self.read("lease", values["object_name"])
            return {"outcome": "observed", "object": obj} if obj is not None else None
        disk_evidence = next(
            (
                e["evidence"]
                for e in row["effects"]
                if e["state"] == "observed"
                and e["carrier_intent"]["effect_kind"] == "rootdisk"
            ),
            None,
        )
        _, dv, pvc = await self.disk(row, expected=disk_evidence or {})
        obj = dv if kind == "rootdisk" else await self.read(kind, values["object_name"])
        if obj is None or (kind == "rootdisk" and pvc is None):
            return None
        # Only public metadata/reference evidence crosses the authority boundary.
        obj.pop("data", None)
        obj.pop("stringData", None)
        result = {"outcome": "observed", "object": obj}
        if kind == "rootdisk":
            result["pvc"] = pvc
        secret_evidence = next(
            (
                e["evidence"]
                for e in row["effects"]
                if e["state"] == "observed"
                and e["carrier_intent"]["effect_kind"] == "cloud_init"
            ),
            None,
        )
        public_effect_observation(
            values,
            self.seal(values, lease),
            result,
            rootdisk=disk_evidence,
            cloud_init=secret_evidence,
            network_profile=row["request"].get("network_profile"),
        )
        return result

    async def exact_previous(self, row, lease):
        observations = {}
        for effect in row["effects"]:
            if effect["state"] != "observed":
                continue
            observation = await self.observation(row, effect, lease)
            if observation is None:
                raise CreationUnproven("creation_observed_object_missing")
            prior = {
                e["carrier_intent"]["effect_kind"]: e["evidence"]
                for e in row["effects"]
                if e["state"] == "observed"
            }
            actual = public_effect_observation(
                effect["carrier_intent"],
                self.seal(effect["carrier_intent"], lease),
                observation,
                rootdisk=prior.get("rootdisk"),
                cloud_init=prior.get("cloud_init"),
                network_profile=row["request"].get("network_profile"),
            )
            if actual != effect["evidence"]:
                raise CreationUnproven("creation_observed_object_changed")
            observations[effect["carrier_intent"]["effect_kind"]] = observation
        return observations

    def values(
        self,
        row,
        reservation,
        kind,
        dv,
        pvc,
        previous,
        rootdisk_source,
        attachment=None,
    ):
        prior = {
            e["carrier_intent"]["effect_kind"]: e["evidence"]
            for e in row["effects"]
            if e["state"] == "observed"
        }
        nonce = uuid5(
            UUID(previous["effect_nonce"] if previous else row["request_id"]), kind
        )
        disk = prior.get("rootdisk")
        resource_enabled = row["controller_configuration"]["version"] == 3
        resource_grant = reservation.get("resource_grant")
        if resource_enabled and not isinstance(resource_grant, dict):
            raise CreationUnproven("resource_reservation_unproven")
        if previous and previous.get("resource_grant") != resource_grant:
            raise CreationUnproven("resource_reservation_changed")
        return {
            "version": (5 if attachment is not None else 4)
            if resource_enabled
            else 3
            if attachment is not None
            else 2,
            **({"resource_grant": resource_grant} if resource_enabled else {}),
            **(
                {
                    "workspace_attachment": attachment,
                    "current_attachment_uid": prior.get("workspace_attach", {}).get(
                        "uid"
                    ),
                }
                if attachment is not None
                else {}
            ),
            "rootdisk_source": rootdisk_source,
            "source": "controller_vm_create",
            "admission_id": str(reservation["admission_id"]),
            "reservation_request_id": str(reservation["request_id"]),
            "intent_digest": reservation["intent_digest"],
            "retry_request_id": row["request_id"],
            "job_id": row["job_id"],
            **(
                {
                    "owner_kind": "thread",
                    "thread_runtime_generation": row["thread_runtime_generation"],
                    "thread_agent_id": row["thread_agent_id"],
                    "thread_attach_token": row["thread_attach_token"],
                    "thread_wake_operation_id": row["thread_wake_operation_id"],
                }
                if row.get("owner_kind") == "thread"
                else {}
            ),
            "provision_generation": row["provision_generation"],
            "request_digest": row["request_digest"],
            "controller_configuration_digest": row["controller_configuration_digest"],
            "expected_pvc_uid": row["expected_pvc_uid"],
            "retained_dv_uid": dv["metadata"]["uid"]
            if row["expected_pvc_uid"]
            else None,
            "current_dv_uid": disk["uid"]
            if disk
            else dv["metadata"]["uid"]
            if row["expected_pvc_uid"]
            else None,
            "current_pvc_uid": disk["pvc_uid"] if disk else row["expected_pvc_uid"],
            "current_secret_uid": prior["cloud_init"]["uid"] if kind == "vm" else None,
            "effect_kind": kind,
            "effect_nonce": str(nonce),
            "object_name": (
                storage_name(row["request"]["workspace_storage"])
                if row["request"].get("workspace_storage")
                else "agent-vm-" + row["job_id"] + "-rootdisk"
            )
            if kind in {"rootdisk", "workspace_attach"}
            else "agent-vm-"
            + row["job_id"]
            + ("-cloudinit" if kind == "cloud_init" else ""),
        }

    async def body(self, row, values):
        request = row["request"]
        if values["effect_kind"] == "workspace_attach":
            from vm_controller.creation_attachment import CreationAttachment

            return CreationAttachment(self).body(row, values)
        key = ""
        if (
            values["effect_kind"] == "cloud_init"
            and self.controller.headscale.is_available
        ):
            key = await self.controller.headscale.create_auth_key(row["job_id"])
            if not key:
                raise CreationUnproven("creation_headscale_unavailable")
        manifest = self.controller.render_template(request, key)
        user_data = manifest.pop("_srwCloudInitUserData", None)
        fingerprint = manifest.pop("_srwSSHHostKeyFingerprint", None)
        templates = manifest["spec"].pop("dataVolumeTemplates", [])
        if len(templates) != 1:
            raise CreationUnproven("creation_rootdisk_template_unproven")
        binding = request.get("workspace_storage")
        name = (
            storage_name(binding)
            if binding
            else "agent-vm-" + row["job_id"] + "-rootdisk"
        )
        for volume in manifest["spec"]["template"]["spec"].get("volumes", []):
            if (
                volume.get("dataVolume", {}).get("name")
                == templates[0]["metadata"]["name"]
            ):
                volume["dataVolume"]["name"] = name
        if binding:
            for metadata in (
                manifest["metadata"],
                manifest["spec"]["template"].setdefault("metadata", {}),
            ):
                metadata.setdefault("labels", {}).update(
                    storage_labels(binding, row["job_id"])
                )
        if values["effect_kind"] == "rootdisk":
            frozen = values["rootdisk_source"]
            if frozen["kind"] in {"golden", "prepared"}:
                templates[0]["spec"]["source"] = {
                    "pvc": {"name": frozen["name"], "namespace": frozen["namespace"]}
                }
                templates[0]["spec"].setdefault("storage", {})["volumeMode"] = (
                    "Filesystem"
                )
            source = templates[0]["spec"].get("source", {}).get("pvc")
            if source is not None:
                source.setdefault("namespace", self.namespace)
            result = {
                "apiVersion": "cdi.kubevirt.io/v1beta1",
                "kind": "DataVolume",
                "metadata": {"name": name},
                "spec": templates[0]["spec"],
            }
            result["metadata"]["labels"] = {
                "srw.io/rootdisk": "true",
                "job-id": row["job_id"],
                **(storage_labels(binding, row["job_id"]) if binding else {}),
            }
        elif values["effect_kind"] == "cloud_init":
            if not user_data or not self.settings._ssh_host_key_fingerprint(
                fingerprint
            ):
                raise CreationUnproven("creation_secret_unproven")
            result = {
                "apiVersion": "v1",
                "kind": "Secret",
                "metadata": {
                    "name": values["object_name"],
                    "annotations": {"srw.io/ssh-host-key-fingerprint": fingerprint},
                },
                "type": "Opaque",
                "stringData": {"userdata": user_data},
            }
        else:
            result = manifest
            if "resource_grant" in values:
                from shared.vm_resource_manifest import conjoin_required_hostname

                required = row["controller_configuration"]["resource_admission"][
                    "template_profile"
                ]["required_affinity"]
                result["spec"]["template"]["spec"].setdefault(
                    "affinity", {}
                ).setdefault("nodeAffinity", {})[
                    "requiredDuringSchedulingIgnoredDuringExecution"
                ] = conjoin_required_hostname(
                    required, values["resource_grant"]["node_name"]
                )
                for meta in (
                    result["metadata"],
                    result["spec"]["template"].setdefault("metadata", {}),
                ):
                    meta.setdefault("annotations", {})[
                        "srw.io/vm-resource-reservation"
                    ] = values["resource_grant"]["id"]
                    meta["annotations"]["srw.io/vm-resource-node-uid"] = values[
                        "resource_grant"
                    ]["node_uid"]
                    meta["annotations"]["srw.io/provision-generation"] = row[
                        "provision_generation"
                    ]
        metadata = result["metadata"]
        frozen = values["rootdisk_source"]
        if values["effect_kind"] == "vm" and frozen["kind"] == "prepared":
            from shared.workspace_preparation import PREPARATION_LABEL, canonical
            from shared.vm_creation_issuance import prepared_source_metadata

            metadata.setdefault("labels", {})[PREPARATION_LABEL] = frozen["artifact"][
                "uid"
            ]
            metadata.setdefault("annotations", {})["srw.io/prepared-artifact"] = (
                canonical(prepared_source_metadata(frozen))
            )
        if metadata["name"] != values["object_name"]:
            raise CreationUnproven("creation_object_name_changed")
        metadata["namespace"] = self.namespace
        metadata.setdefault("labels", {}).update(
            {
                "srw.io/owner-kind": row.get("owner_kind", "job"),
                "srw.io/owner-id": row["job_id"],
            }
        )
        metadata.setdefault("annotations", {}).update(
            {
                EFFECT_NONCE_ANNOTATION: values["effect_nonce"],
                REQUEST_ANNOTATION: row["request_id"],
                "srw.io/provision-generation": row["provision_generation"],
            }
        )
        return result

    async def create_object(self, kind, body):
        kwargs = {"namespace": self.namespace, "body": body}
        if kind == "cloud_init":
            method = self.controller.core_api.create_namespaced_secret
        else:
            method = self.controller.k8s_client.create_namespaced_custom_object
            kwargs.update(
                group="cdi.kubevirt.io" if kind == "rootdisk" else "kubevirt.io",
                version="v1beta1" if kind == "rootdisk" else "v1",
                plural="datavolumes" if kind == "rootdisk" else "virtualmachines",
            )
        return await asyncio.to_thread(method, **kwargs)

    async def require_vm_absent(self, row):
        # A same-name VM without this ledger's issued VM effect is not an
        # adoption candidate, even when its generation matches. Creating its
        # missing disk or Secret could make that unproven guest executable.
        if await self.read("vm", "agent-vm-" + row["job_id"]) is not None:
            raise CreationUnproven("creation_existing_vm_unproven")

    @_creation_invocation("create")
    async def run(self, payload, *, observe_only=False):
        base = {
            "job_id": payload.get("job_id"),
            "provision_generation": payload.get("provision_generation"),
        }
        from vm_controller.creation_sources import GoldenWaiting
        from vm_controller.creation_preparation import PreparedWaiting

        diagnostic_token = _CREATION_DIAGNOSTIC_STAGE.set("protocol")
        try:
            if observe_only:
                return await self._run(payload, observe_only=True)
            return await self._run(payload)
        except PreparedWaiting:
            return {**base, "status": "creation_pending", "reason": "preparation_wait"}
        except GoldenWaiting:
            return {**base, "status": "creation_pending", "reason": "golden_wait"}
        except (CreationUnproven, ValueError, KeyError, TypeError) as exc:
            code = (
                exc.args[0]
                if (
                    type(exc) is CreationUnproven
                    and len(exc.args) == 1
                    and type(exc.args[0]) is str
                    and exc.args[0] in _SAFE_CREATION_REASON_CODES
                )
                else "none"
            )
            stage = _CREATION_DIAGNOSTIC_STAGE.get()
            logging.getLogger(__name__).warning(
                "VM creation evidence refusal: stage=%s family=%s code=%s location=%s",
                stage if stage in _SAFE_CREATION_STAGES else "unknown",
                _creation_exception_family(exc),
                code,
                _creation_exception_location(exc),
            )
            return {
                **base,
                "status": "creation_attention",
                "reason": code
                if code in DISK_REFUSALS
                else "creation_evidence_unproven",
            }
        except Exception:
            # No API response or credential material is returned or logged.
            return {
                **base,
                "status": "creation_pending",
                "reason": "creation_observation_pending",
            }
        finally:
            _CREATION_DIAGNOSTIC_STAGE.reset(diagnostic_token)

    async def _run(self, payload, *, observe_only=False):
        request = dict(payload)
        envelope = request.pop("creation_retry")
        if (
            not isinstance(envelope, dict)
            or set(envelope)
            != {
                "version",
                "request_id",
                "claim_token",
                "request_digest",
                "controller_configuration_digest",
            }
            or type(envelope["version"]) is not int
            or envelope["version"] != 1
            or self.secret is None
        ):
            raise CreationUnproven("creation_protocol_unproven")
        for key in ("request_id", "claim_token"):
            if str(UUID(envelope[key])) != envelope[key]:
                raise CreationUnproven("creation_protocol_unproven")
        if canonical_request_digest(request) != envelope["request_digest"]:
            raise CreationUnproven("creation_request_changed")
        base = {
            "job_id": request["job_id"],
            "provision_generation": request["provision_generation"],
        }
        pending = {
            **base,
            "status": "creation_pending",
            "reason": "creation_observation_pending",
        }
        issued_this_poll = False
        scope_marked = False
        vm_effect_marked = False
        for _ in range(9):
            _mark_creation_stage("inspect")
            row = await self.authority("inspect", request_id=envelope["request_id"])
            if (
                any(
                    row.get(key) != value
                    for key, value in {
                        **base,
                        "request_id": envelope["request_id"],
                        "request_digest": envelope["request_digest"],
                        "controller_configuration_digest": envelope[
                            "controller_configuration_digest"
                        ],
                    }.items()
                )
                or row["request"] != request
            ):
                raise CreationUnproven("creation_request_changed")
            if not scope_marked:
                _creation_scope_marker("create", row)
                scope_marked = True
            if observe_only:
                if row["state"] != "reconciling":
                    raise CreationUnproven("creation_source_not_active")
                return pending
            effects = row["effects"]
            latest = effects[-1] if effects else None
            if not vm_effect_marked:
                vm_effect_marked = _creation_vm_effect_marker("create", latest)
            if row["state"] == "reconciling" and _needs_another_step(latest):
                _mark_creation_stage("lost_volume")
                await self.refuse_lost_volume(row)
            lease = None
            if row.get("creation_carrier_uid"):
                _mark_creation_stage("carrier_read")
                lease = await self.read(
                    "lease", "srw-cleanup-" + UUID(row["creation_admission_id"]).hex
                )
                if not lease or lease["metadata"]["uid"] != row["creation_carrier_uid"]:
                    raise CreationUnproven("creation_carrier_changed")
                verify_creation_carrier(lease, secret=self.secret)
                _mark_creation_stage("prior_effects")
                observations = await self.exact_previous(row, lease)
                from vm_controller.creation_sources import source_manager

                _mark_creation_stage("source_release")
                await source_manager(self.controller, row).release_completed(row)
                if latest and latest["state"] == "issued":
                    _mark_creation_stage("effect_observation")
                    observation = await self.observation(row, latest, lease)
                    if observation is None:
                        return pending
                    result = await self.authority(
                        "observe-effect",
                        request_id=row["request_id"],
                        carrier=self.seal(latest["carrier_intent"], lease),
                        observation=observation,
                    )
                    if result.get("recorded") is not True:
                        return pending
                    continue
                if (
                    latest
                    and latest["state"] == "observed"
                    and latest["carrier_intent"]["effect_kind"] == "vm"
                ):
                    _mark_creation_stage("effect_settle")
                    result = await self.authority(
                        "settle-adopted",
                        request_id=row["request_id"],
                        carrier=self.seal(latest["carrier_intent"], lease),
                        observations=observations,
                    )
                    if result.get("settled") is not True:
                        return pending
                    vm = latest["evidence"]
                    source = latest["carrier_intent"].get("rootdisk_source", {})
                    prepared = {}
                    if source.get("kind") == "prepared":
                        from shared.vm_creation_issuance import (
                            prepared_source_metadata,
                        )

                        prepared = {"preparation": prepared_source_metadata(source)}
                    return {
                        **prepared,
                        **base,
                        "status": "created",
                        "vm_name": vm["name"],
                        "namespace": self.namespace,
                        "vm_uid": vm["uid"],
                        "rootdisk_pvc_uid": vm["pvc_uid"],
                        "ssh_host_key_fingerprint": vm["ssh_host_key_fingerprint"],
                    }
            if row["state"] in {
                "succeeded",
                "settled",
                "cancel_requested",
                "attention",
            }:
                raise CreationUnproven("creation_source_not_active")
            if issued_this_poll:
                return pending
            # Already-issued VM observation/adoption returned above. All paths
            # below would grant a fresh effect and require authoritative absence.
            _mark_creation_stage("prepublish_absence")
            vm_name = "agent-vm-" + row["job_id"]
            full = {**pending, "reason": "capacity_wait"}
            if await self.controller._previous_vm_wait(vm_name):
                return {**full, "waits_for_vm": vm_name}
            await self.require_vm_absent(row)
            _mark_creation_stage("configuration")
            resolved = resolve_creation_configuration(self.controller, request)
            if resolved["request_digest"] != row[
                "request_digest"
            ] or not _resolved_configuration_matches_frozen(resolved, row):
                raise CreationUnproven("creation_configuration_changed")
            _mark_creation_stage("capacity")
            if wait := await self.controller._capacity_wait(vm_name):
                return {**full, "waits_for_vm": wait.get("waits_for_vm")}
            from shared.vm_creation_attachment import attachment_effect_kinds
            from vm_controller.creation_attachment import CreationAttachment

            _mark_creation_stage("stage_plan")
            stages = attachment_effect_kinds(request)
            attachment_stage = request.get("workspace_storage") is not None and not any(
                effect["state"] == "observed"
                and effect["carrier_intent"]["effect_kind"] == "workspace_attach"
                for effect in effects
            )
            _mark_creation_stage("disk_pre_authorize")
            _, dv, pvc = await self.disk(row, require_attachment=not attachment_stage)
            if (
                not any(
                    effect["carrier_intent"]["effect_kind"] == "rootdisk"
                    for effect in effects
                )
                and row["expected_pvc_uid"] is None
                and (dv is not None or pvc is not None)
            ):
                raise CreationUnproven("creation_existing_disk_unproven")
            observed = {
                key: row[key]
                for key in (
                    "job_id",
                    "provision_generation",
                    "request_digest",
                    "controller_configuration_digest",
                    "expected_pvc_uid",
                )
            }
            _mark_creation_stage("authorize")
            reservation = await self.authority(
                "authorize",
                request_id=row["request_id"],
                claim_token=envelope["claim_token"],
                observed=observed,
            )
            if reservation.get("allowed") is not True:
                return pending
            if reservation.get("resource_grant") is not None:
                from shared.vm_resource_admission import ResourceAdmissionError
                from shared.vm_resource_effect_node import fresh_resource_effect_node

                try:
                    _mark_creation_stage("resource_node")
                    await fresh_resource_effect_node(
                        self.controller,
                        row,
                        reservation["resource_grant"],
                    )
                except ResourceAdmissionError as exc:
                    raise CreationUnproven(str(exc)) from None
            previous = latest["carrier_intent"] if latest else None
            kind = (
                (
                    previous["effect_kind"]
                    if latest["state"] == "rejected"
                    else stages[stages.index(previous["effect_kind"]) + 1]
                )
                if latest
                else stages[0]
            )
            from vm_controller.creation_sources import source_manager

            sources = source_manager(self.controller, row)
            frozen = previous.get("rootdisk_source") if previous else None
            _mark_creation_stage("source_prepare")
            rootdisk_source = (
                await sources.prepare(row, frozen) if kind == "rootdisk" else frozen
            )
            if rootdisk_source is None and kind != "workspace_attach":
                raise CreationUnproven("creation_rootdisk_source_unproven")
            attachment = previous.get("workspace_attachment") if previous else None
            if kind == "workspace_attach":
                _mark_creation_stage("attachment_prepare")
                attachment = await CreationAttachment(self).prepare(row, attachment)
            _mark_creation_stage("effect_values")
            values = self.values(
                row, reservation, kind, dv, pvc, previous, rootdisk_source, attachment
            )
            _effect_stage(kind, "carrier_publish")
            carrier = await self.publish(values, prior=previous)
            if lease and carrier["metadata"]["uid"] != lease["metadata"]["uid"]:
                raise CreationUnproven("creation_carrier_changed")
            _effect_stage(kind, "postpublish_previous")
            await self.exact_previous(row, carrier)
            _effect_stage(kind, "postpublish_disk")
            await self.disk(row, require_attachment=kind != "workspace_attach")
            _effect_stage(kind, "postpublish_absence")
            await self.require_vm_absent(row)
            if kind == "workspace_attach":
                _effect_stage(kind, "attachment_validate")
                await CreationAttachment(self).validate(row, attachment)
            _effect_stage(kind, "render_body")
            body = (
                None
                if kind == "rootdisk" and row["expected_pvc_uid"]
                else await self.body(row, values)
            )
            if kind == "rootdisk" or (
                kind != "workspace_attach" and row.get("prepared_origin") is not None
            ):
                _effect_stage(kind, "source_validate")
                await sources.validate(row, rootdisk_source)
            if kind == "vm" and (
                row["request"].get("network_profile") is not None
                or row["controller_configuration"]["version"] == 3
            ):
                from shared.vm_resource_manifest import validate_final_vm_manifest

                _effect_stage(kind, "final_manifest")
                validate_final_vm_manifest(
                    body,
                    template_text=self.controller.template_text,
                    request=row["request"],
                    configuration=row["controller_configuration"],
                    effect_intent=values,
                    reservation_hostname=(
                        values["resource_grant"]["node_name"]
                        if "resource_grant" in values
                        else None
                    ),
                )
            _effect_stage(kind, "begin_effect")
            grant = await self.authority(
                "begin-effect",
                request_id=row["request_id"],
                claim_token=envelope["claim_token"],
                carrier=carrier,
            )
            if grant.get("actuation_allowed") is not True:
                return pending
            # Only a recognized refusal in these guards proves this handler
            # never entered a create method with its winning grant.
            try:
                _effect_stage(kind, "grant_carrier_read")
                current = await self.read("lease", carrier["metadata"]["name"])
                if current is not None:
                    try:
                        current_values = verify_creation_carrier(
                            current, secret=self.secret
                        )
                    except ValueError as exc:
                        if type(exc) is CreationUnproven:
                            raise
                        raise CreationUnproven("creation_carrier_changed") from None
                else:
                    current_values = None
                if (
                    not current
                    or current["metadata"]["uid"] != carrier["metadata"]["uid"]
                    or current_values != values
                ):
                    raise CreationUnproven("creation_carrier_changed")
                _effect_stage(kind, "grant_previous")
                await self.exact_previous(row, current)
                _effect_stage(kind, "grant_disk")
                disk_name, _, _ = await self.disk(
                    row, require_attachment=kind != "workspace_attach"
                )
                _effect_stage(kind, "grant_absence")
                await self.require_vm_absent(row)
                if kind == "workspace_attach":
                    _effect_stage(kind, "attachment_validate")
                    try:
                        await CreationAttachment(self).validate(row, attachment)
                    except ValueError as exc:
                        if type(exc) is CreationUnproven:
                            raise
                        raise CreationUnproven(
                            "workspace_attachment_unproven"
                        ) from None
                if kind == "rootdisk" or (
                    kind != "workspace_attach"
                    and row.get("prepared_origin") is not None
                ):
                    _effect_stage(kind, "grant_source_validate")
                    try:
                        await sources.validate(row, rootdisk_source)
                    except ValueError as exc:
                        if type(exc) is CreationUnproven:
                            raise
                        raise CreationUnproven(
                            "creation_rootdisk_source_unproven"
                        ) from None
                if "resource_grant" in values:
                    from shared.vm_resource_admission import ResourceAdmissionError
                    from shared.vm_resource_effect_node import (
                        targeted_resource_effect_node,
                    )

                    try:
                        _mark_creation_stage("resource_node")
                        await targeted_resource_effect_node(
                            self.controller,
                            row,
                            values["resource_grant"],
                            pvc_name=disk_name if row["expected_pvc_uid"] else None,
                        )
                    except ResourceAdmissionError as exc:
                        raise CreationUnproven(str(exc)) from None
            except CreationUnproven as exc:
                if (
                    type(exc) is not CreationUnproven
                    or len(exc.args) != 1
                    or type(exc.args[0]) is not str
                ):
                    raise
                # PostgreSQL has a closed list of reasons for a grant that was
                # not used. Only this one is tried again, and the next try names
                # the lost volume.
                reason = (
                    RETRYABLE_NOT_ATTEMPTED_REASON
                    if exc.args[0] == DISK_UNUSABLE
                    else exc.args[0]
                )
                if reason not in NOT_ATTEMPTED_REASONS:
                    raise
                receipt = grant.get("issuer_receipt")
                if type(receipt) is not str:
                    return pending
                try:
                    await self.authority(
                        "record-not-attempted",
                        request_id=row["request_id"],
                        effect_nonce=values["effect_nonce"],
                        carrier=carrier,
                        issuer_receipt=receipt,
                        reason=reason,
                    )
                except Exception:
                    return pending
                return pending
            if kind == "vm" and not vm_effect_marked:
                vm_effect_marked = _creation_vm_effect_marker(
                    "create", {"carrier_intent": current_values}
                )
            if body is not None:
                try:
                    _effect_stage(kind, "api_create")
                    if kind == "workspace_attach":
                        await CreationAttachment(self).create(body, attachment)
                    else:
                        await self.create_object(kind, body)
                except ApiException as exc:
                    try:
                        status = json.loads(exc.body or "null")
                        if (
                            not isinstance(status, dict)
                            or status.get("code") != exc.status
                        ):
                            return pending
                        rejection = {"outcome": "rejected", "api_status": status}
                        public_effect_observation(values, carrier, rejection)
                    except (ValueError, TypeError):
                        return pending
                    await self.authority(
                        "observe-effect",
                        request_id=row["request_id"],
                        carrier=carrier,
                        observation=rejection,
                    )
                    return pending
                except Exception:
                    return pending
            # Inspect again, then record exact read-back of this issued nonce.
            issued_this_poll = True
        return pending


@_creation_invocation("carrier")
async def reconcile_creation_carrier(controller, carrier, *, _observe_only=False):
    """Restart observation/cancellation entry; never grants another create."""
    actuator = CreationActuator(controller)
    lease = carrier["creation_lease"]
    values = verify_creation_carrier(lease, secret=actuator.secret)
    current = await actuator.read("lease", lease["metadata"]["name"])
    if not current or current["metadata"]["uid"] != lease["metadata"]["uid"]:
        raise CreationUnproven("creation_carrier_changed")
    verify_creation_carrier(current, secret=actuator.secret)
    row = await actuator.authority("inspect", request_id=values["retry_request_id"])
    if row.get("creation_carrier_uid") != current["metadata"]["uid"]:
        raise CreationUnproven("creation_carrier_changed")
    _creation_scope_marker("carrier", row)
    if row["state"] == "cancel_requested" and not _observe_only:
        from shared.vm_creation_disposition import disposition_identity
        from vm_controller.creation_disposition import CreationDisposer

        await CreationDisposer(controller).run(disposition_identity(row))
        return False
    observations = await actuator.exact_previous(row, current)
    from vm_controller.creation_sources import source_manager

    await source_manager(controller, row).release_completed(row)
    latest = row["effects"][-1] if row["effects"] else None
    _creation_vm_effect_marker("carrier", latest)
    if latest and latest["state"] == "issued":
        observation = await actuator.observation(row, latest, current)
        if observation is not None:
            await actuator.authority(
                "observe-effect",
                request_id=row["request_id"],
                carrier=actuator.seal(latest["carrier_intent"], current),
                observation=observation,
            )
    elif (
        latest
        and latest["state"] == "observed"
        and latest["carrier_intent"]["effect_kind"] == "vm"
    ):
        await actuator.authority(
            "settle-adopted",
            request_id=row["request_id"],
            carrier=actuator.seal(latest["carrier_intent"], current),
            observations=observations,
        )
    return False  # Preserve the carrier/tombstone even after exact adoption.
