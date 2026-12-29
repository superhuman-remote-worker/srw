"""Controller effects use real provenance validators and fault-injected API stores."""

import asyncio
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
import json
import logging
from threading import Barrier, BrokenBarrierError, Lock
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import httpx
import pytest
from kubernetes.client.exceptions import ApiException

from vm_controller import controller as settings
from vm_controller.creation_configuration import resolve_creation_configuration
from shared.vm_creation_issuance import (
    canonical_configuration_digest,
    public_effect_observation,
    verify_creation_carrier,
)

SECRET = b"creation-actuation-test-secret-at-least-32-bytes"
ISSUER_RECEIPT = "7" * 64


def creation_invocation_markers(caplog):
    prefix = "VM creation reconcile marker "
    return [
        json.loads(message[len(prefix) :])
        for record in caplog.records
        if record.name == "vm_controller.creation_actuation"
        for message in (record.getMessage(),)
        if message.startswith(prefix)
    ]


async def poll_until_terminal(create, payload, *, limit=4):
    """Drive the controller's separate effect polls for legacy assertions."""
    for _ in range(limit):
        result = await create(payload)
        if result["status"] != "creation_pending":
            return result
    return result


def signed_client(ctrl):
    """The orchestrator's HTTP client, with this controller behind it."""
    ctrl._verify_lifecycle_request = AsyncMock(return_value=True)

    async def post(path, *, json, timeout):
        assert path == "/vm-creation/create"
        reply = await ctrl.http_creation_retry(
            SimpleNamespace(json=AsyncMock(return_value=json))
        )
        return httpx.Response(
            reply.status,
            text=reply.text,
            request=httpx.Request("POST", "http://controller.test" + path),
        )

    return SimpleNamespace(post=post)


class API:
    def __init__(self):
        self.objects = {}
        self.writes = []
        self.lost = set()
        self._mutation_lock = Lock()

    def read(self, kind, name):
        if (kind, name) not in self.objects:
            raise ApiException(status=404)
        return deepcopy(self.objects[kind, name])

    def create(self, body):
        body = deepcopy(body)
        kind, name = body["kind"], body["metadata"]["name"]
        with self._mutation_lock:
            self.writes.append(kind)
            if (kind, name) in self.objects:
                raise ApiException(status=409)
            body["metadata"].update(uid=str(uuid4()), resourceVersion="1")
            self.objects[kind, name] = body
            if kind == "DataVolume":
                self.objects["PersistentVolumeClaim", name] = {
                    "apiVersion": "v1",
                    "kind": "PersistentVolumeClaim",
                    "metadata": {
                        **deepcopy(body["metadata"]),
                        "uid": str(uuid4()),
                        "ownerReferences": [
                            {
                                "kind": "DataVolume",
                                "uid": body["metadata"]["uid"],
                                "controller": True,
                            }
                        ],
                    },
                    "status": {"phase": "Pending"},
                }
        if kind in self.lost:
            self.lost.remove(kind)
            raise TimeoutError("reply lost after acceptance")
        return deepcopy(body)

    def replace(self, body):
        with self._mutation_lock:
            old = self.read("Lease", body["metadata"]["name"])
            if (
                old["metadata"]["resourceVersion"]
                != body["metadata"]["resourceVersion"]
            ):
                raise ApiException(status=409)
            body = deepcopy(body)
            body["metadata"]["resourceVersion"] = str(
                int(old["metadata"]["resourceVersion"]) + 1
            )
            self.objects["Lease", body["metadata"]["name"]] = body
        return deepcopy(body)


def test_fake_kubernetes_create_rejects_a_simultaneous_same_name_lease(monkeypatch):
    """Only one handler can publish the UID later used to seal its carrier."""
    api = API()
    original_uuid4 = uuid4
    both_checked_absence = Barrier(2)
    start = Barrier(3)

    def gated_uuid4():
        try:
            both_checked_absence.wait(timeout=2)
        except BrokenBarrierError:
            # Once create is atomic the second worker cannot reach this point.
            pass
        return original_uuid4()

    monkeypatch.setattr("tests.test_vm_creation_actuation.uuid4", gated_uuid4)
    lease = {
        "apiVersion": "coordination.k8s.io/v1",
        "kind": "Lease",
        "metadata": {"name": "same-carrier", "namespace": "test"},
        "spec": {"holderIdentity": "owner"},
    }

    def create():
        start.wait(timeout=3)
        try:
            return api.create(lease)
        except ApiException as exc:
            return exc.status

    with ThreadPoolExecutor(max_workers=2) as pool:
        first, second = pool.submit(create), pool.submit(create)
        start.wait(timeout=3)
        outcomes = [first.result(timeout=5), second.result(timeout=5)]

    accepted = [value for value in outcomes if isinstance(value, dict)]
    assert len(accepted) == 1
    assert [value for value in outcomes if value == 409] == [409]
    assert (
        api.read("Lease", "same-carrier")["metadata"]["uid"]
        == accepted[0]["metadata"]["uid"]
    )


def test_fake_kubernetes_replace_enforces_one_resource_version_winner(monkeypatch):
    """Two sealers reading one version cannot both report a successful CAS."""
    api = API()
    lease = api.create(
        {
            "apiVersion": "coordination.k8s.io/v1",
            "kind": "Lease",
            "metadata": {"name": "same-carrier", "namespace": "test"},
            "spec": {"holderIdentity": "owner"},
        }
    )
    original_read = api.read
    both_read_old_version = Barrier(2)
    start = Barrier(3)

    def gated_read(kind, name):
        value = original_read(kind, name)
        try:
            both_read_old_version.wait(timeout=2)
        except BrokenBarrierError:
            # Atomic replace holds the second worker until the first commits.
            pass
        return value

    monkeypatch.setattr(api, "read", gated_read)

    def replace():
        start.wait(timeout=3)
        try:
            return api.replace(lease)
        except ApiException as exc:
            return exc.status

    with ThreadPoolExecutor(max_workers=2) as pool:
        first, second = pool.submit(replace), pool.submit(replace)
        start.wait(timeout=3)
        outcomes = [first.result(timeout=5), second.result(timeout=5)]

    accepted = [value for value in outcomes if isinstance(value, dict)]
    assert len(accepted) == 1
    assert [value for value in outcomes if value == 409] == [409]
    assert original_read("Lease", "same-carrier")["metadata"]["resourceVersion"] == "2"


class Authority:
    def __init__(self, resolved):
        self.row = {
            **resolved,
            "request_id": str(uuid4()),
            "job_id": resolved["request"]["job_id"],
            "provision_generation": resolved["request"]["provision_generation"],
            "expected_pvc_uid": None,
            "state": "reconciling",
            "effects": [],
            "creation_admission_id": str(uuid4()),
            "creation_carrier_uid": None,
        }
        self.reservation = {
            "allowed": True,
            "admission_id": self.row["creation_admission_id"],
            "request_id": str(uuid4()),
            "intent_digest": "sha256:" + "a" * 64,
        }
        self.deny = False
        self.lost_grant = False
        self.settled = False
        self.surrenders = []
        self.surrender_error = None
        self.surrender_reply_lost = False

    async def call(self, path, payload, *, operation):
        assert operation == "creation_retry_" + path.rsplit("/", 1)[1].replace("-", "_")
        method = path.rsplit("/", 1)[1]
        if method == "inspect":
            return deepcopy(self.row)
        if method == "authorize":
            return {"allowed": False} if self.deny else self.reservation
        values = verify_creation_carrier(payload["carrier"], secret=SECRET)
        if method == "begin-effect":
            if self.deny:
                return {"actuation_allowed": False, "reason": "cancelled"}
            for effect in self.row["effects"]:
                if effect["carrier_intent"]["effect_nonce"] == values["effect_nonce"]:
                    return {"actuation_allowed": False, "effect_state": effect["state"]}
            assert not any(x["state"] == "issued" for x in self.row["effects"])
            self.row["effects"].append(
                {"carrier_intent": values, "state": "issued", "evidence": {}}
            )
            self.row["creation_carrier_uid"] = payload["carrier"]["metadata"]["uid"]
            if self.lost_grant:
                self.lost_grant = False
                raise TimeoutError("grant reply lost")
            return {"actuation_allowed": True, "issuer_receipt": ISSUER_RECEIPT}
        if method == "record-not-attempted":
            self.surrenders.append(deepcopy(payload))
            if self.surrender_error is not None:
                raise self.surrender_error
            assert payload["issuer_receipt"] == ISSUER_RECEIPT
            assert payload["effect_nonce"] == values["effect_nonce"]
            effect = next(
                x for x in self.row["effects"] if x["carrier_intent"] == values
            )
            effect["state"] = "rejected"
            effect["evidence"] = {
                "outcome": "not_attempted",
                "reason": payload["reason"],
            }
            self.row["state"] = (
                "queued"
                if payload["reason"] == "resource_inventory_unavailable"
                else "attention"
            )
            if self.surrender_reply_lost:
                raise TimeoutError("surrender reply lost after acceptance")
            return {"recorded": True, "effect_state": "rejected"}
        if method == "observe-effect":
            effect = next(
                x for x in self.row["effects"] if x["carrier_intent"] == values
            )
            prior = {
                x["carrier_intent"]["effect_kind"]: x["evidence"]
                for x in self.row["effects"]
                if x["state"] == "observed"
            }
            effect["evidence"] = public_effect_observation(
                values,
                payload["carrier"],
                payload["observation"],
                rootdisk=prior.get("rootdisk"),
                cloud_init=prior.get("cloud_init"),
            )
            effect["state"] = effect["evidence"]["outcome"]
            return {"recorded": True, "effect_state": effect["state"]}
        if method == "settle-adopted":
            self.settled = True
            self.row["state"] = "succeeded"
            return {"settled": True}
        raise AssertionError(method)


@pytest.fixture
def setup(monkeypatch):
    monkeypatch.setenv("VM_LIFECYCLE_HMAC_SECRET", SECRET.decode())
    monkeypatch.setattr(settings, "LIFECYCLE_HMAC_SECRET", SECRET)
    monkeypatch.setattr(settings, "VM_PERSISTENT_ROOTDISK", True)
    monkeypatch.setattr(settings, "VM_GOLDEN_IMAGE_ENABLED", False)
    ctrl = settings.VMController.__new__(settings.VMController)
    ctrl.template_text = "template"
    ctrl.cloud_init_text = "cloud-init"
    ctrl.headscale = SimpleNamespace(is_available=False)
    ctrl._capacity_wait = AsyncMock(return_value=None)
    ctrl._active_recovery_pins = AsyncMock(return_value=())
    api = API()
    ctrl.k8s_client = SimpleNamespace(
        get_namespaced_custom_object=lambda **kw: api.read(
            "DataVolume" if kw["plural"] == "datavolumes" else "VirtualMachine",
            kw["name"],
        ),
        create_namespaced_custom_object=lambda **kw: api.create(kw["body"]),
    )
    ctrl.core_api = SimpleNamespace(
        read_namespaced_persistent_volume_claim=lambda **kw: api.read(
            "PersistentVolumeClaim", kw["name"]
        ),
        read_namespaced_secret=lambda **kw: api.read("Secret", kw["name"]),
        create_namespaced_secret=lambda **kw: api.create(kw["body"]),
    )
    ctrl.coordination_api = SimpleNamespace(
        read_namespaced_lease=lambda **kw: api.read("Lease", kw["name"]),
        create_namespaced_lease=lambda **kw: api.create(kw["body"]),
        replace_namespaced_lease=lambda **kw: api.replace(kw["body"]),
    )
    request = {
        "job_id": str(uuid4()),
        "provision_generation": str(uuid4()),
        "entity_type": "job",
    }
    resolved = resolve_creation_configuration(ctrl, request)
    authority = Authority(resolved)
    ctrl._workspace_cleanup_authority_request = authority.call
    name = "agent-vm-" + request["job_id"]

    def render(*args):
        return {
            "apiVersion": "kubevirt.io/v1",
            "kind": "VirtualMachine",
            "metadata": {"name": name},
            "spec": {
                "dataVolumeTemplates": [
                    {
                        "metadata": {"name": name + "-rootdisk"},
                        "spec": {
                            "source": {
                                "registry": {"url": "docker://" + args[0]["vm_image"]}
                            }
                        },
                    }
                ],
                "template": {
                    "spec": {
                        "volumes": [
                            {
                                "name": "rootdisk",
                                "dataVolume": {"name": name + "-rootdisk"},
                            },
                            {
                                "name": "cloud-init",
                                "cloudInitNoCloud": {
                                    "secretRef": {"name": name + "-cloudinit"}
                                },
                            },
                        ]
                    }
                },
            },
            "_srwCloudInitUserData": "private-host-key",
            "_srwSSHHostKeyFingerprint": "SHA256:" + "A" * 43,
        }

    ctrl.render_template = render
    payload = {
        **resolved["request"],
        "creation_retry": {
            "version": 1,
            "request_id": authority.row["request_id"],
            "claim_token": str(uuid4()),
            "request_digest": resolved["request_digest"],
            "controller_configuration_digest": resolved[
                "controller_configuration_digest"
            ],
        },
    }
    return ctrl, api, authority, payload


@pytest.fixture
def profiled_setup(setup, monkeypatch):
    from shared.vm_network_profile import NETWORK_PROFILE
    from tests.test_vm_resource_template import shipped_template

    image = "registry.example/srw-vm@sha256:" + "a" * 64
    monkeypatch.setenv("VM_NETWORK_PROFILE_ENABLED", "true")
    monkeypatch.setenv("VM_NETWORK_PROFILE_IMAGE_ALLOWLIST", image)
    monkeypatch.setattr(settings, "VM_NODE_SELECTOR", {})
    monkeypatch.setattr(settings, "VM_TOLERATIONS", [])
    monkeypatch.setattr(
        settings, "_inject_ssh_host_key", lambda value: (value, "SHA256:" + "A" * 43)
    )
    ctrl, api, authority, payload = setup
    ctrl.template_text = shipped_template()
    ctrl.cloud_init_text = "#cloud-config"
    ctrl.render_template = settings.VMController.render_template.__get__(ctrl)
    request = {
        **authority.row["request"],
        "vm_image": image,
        "network_profile": NETWORK_PROFILE,
        "cpu_cores": 2,
        "memory": "512Mi",
        "disk_size": "32Gi",
    }
    resolved = resolve_creation_configuration(ctrl, request)
    authority.row.update(resolved)
    payload.update(resolved["request"])
    payload["creation_retry"].update(
        request_digest=resolved["request_digest"],
        controller_configuration_digest=resolved["controller_configuration_digest"],
    )
    return ctrl, api, authority, payload


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("guard", "reason"),
    [
        ("carrier", "creation_carrier_changed"),
        ("previous", "creation_observed_object_missing"),
        ("previous", "creation_observed_object_changed"),
        ("disk", "retained_disk_changed"),
        ("disk", "workspace_recovery_held"),
        ("disk", "workspace_attachment_unproven"),
        ("absence", "creation_existing_vm_unproven"),
        ("source", "creation_rootdisk_source_unproven"),
    ],
)
async def test_winning_unused_grant_surrenders_exact_guard_refusal(
    setup, monkeypatch, caplog, guard, reason
):
    """A recognized refusal sends its private winning receipt before any POST."""
    from vm_controller import creation_actuation
    from vm_controller.creation_actuation import CreationActuator, CreationUnproven
    from vm_controller.creation_sources import GoldenSources

    ctrl, api, authority, payload = setup
    actuator = CreationActuator(ctrl)

    def refusal():
        if guard in {"carrier", "source"}:
            raise ValueError("token=private-auth-value")
        raise CreationUnproven(reason)

    if guard == "carrier":
        original = creation_actuation.verify_creation_carrier

        def verify(*args, **kwargs):
            if authority.row["effects"]:
                refusal()
            return original(*args, **kwargs)

        monkeypatch.setattr(creation_actuation, "verify_creation_carrier", verify)
    else:
        owner, method = {
            "previous": (CreationActuator, "exact_previous"),
            "disk": (CreationActuator, "disk"),
            "absence": (CreationActuator, "require_vm_absent"),
            "source": (GoldenSources, "validate"),
        }[guard]
        original = getattr(owner, method)

        async def check(self, *args, **kwargs):
            if authority.row["effects"]:
                refusal()
            return await original(self, *args, **kwargs)

        monkeypatch.setattr(owner, method, check)

    result = await actuator.run(payload)

    assert result["status"] == "creation_pending"
    assert api.writes == ["Lease"]
    effect = authority.row["effects"][0]
    assert effect["state"] == "rejected"
    assert effect["evidence"] == {"outcome": "not_attempted", "reason": reason}
    assert authority.surrenders == [
        {
            "request_id": authority.row["request_id"],
            "effect_nonce": effect["carrier_intent"]["effect_nonce"],
            "carrier": api.read(
                "Lease",
                "srw-cleanup-"
                + authority.row["creation_admission_id"].replace("-", ""),
            ),
            "issuer_receipt": ISSUER_RECEIPT,
            "reason": reason,
        }
    ]
    assert ISSUER_RECEIPT not in caplog.text
    assert "private-auth-value" not in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure", ["refused", "timeout", "lost_reply", "missing_receipt"]
)
async def test_guard_refusal_is_terminal_even_without_surrender_ack(
    setup, monkeypatch, failure
):
    from vm_controller.creation_actuation import CreationActuator, CreationUnproven

    ctrl, api, authority, payload = setup
    original = CreationActuator.exact_previous

    async def refuse(self, row, carrier):
        if authority.row["effects"]:
            raise CreationUnproven("creation_observed_object_changed")
        return await original(self, row, carrier)

    monkeypatch.setattr(CreationActuator, "exact_previous", refuse)
    if failure == "missing_receipt":
        original_call = authority.call

        async def old_server(path, body, *, operation):
            result = await original_call(path, body, operation=operation)
            if path.endswith("begin-effect") and result.get("actuation_allowed"):
                result.pop("issuer_receipt")
            return result

        ctrl._workspace_cleanup_authority_request = old_server
    elif failure == "refused":
        authority.surrender_error = ValueError("receipt refused")
    elif failure == "timeout":
        authority.surrender_error = TimeoutError("surrender timed out")
    else:
        authority.surrender_reply_lost = True

    result = await ctrl._do_create_serialized(payload)

    assert result["status"] == "creation_pending"
    assert api.writes == ["Lease"]
    assert len(authority.surrenders) == (0 if failure == "missing_receipt" else 1)
    assert authority.row["effects"][0]["state"] == (
        "rejected" if failure == "lost_reply" else "issued"
    )


@pytest.mark.asyncio
async def test_immediate_post_entry_failure_never_surrenders(setup, monkeypatch):
    from vm_controller.creation_actuation import CreationActuator

    ctrl, api, authority, payload = setup
    calls = []

    async def failed_after_entry(self, kind, body):
        calls.append(kind)
        raise TimeoutError("reply lost after create-method entry")

    monkeypatch.setattr(CreationActuator, "create_object", failed_after_entry)
    result = await ctrl._do_create_serialized(payload)
    assert result["status"] == "creation_pending"
    assert calls == ["rootdisk"]
    assert api.writes == ["Lease"]
    assert authority.surrenders == []
    assert authority.row["effects"][0]["state"] == "issued"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error",
    [ValueError("unexpected validation error"), "unsupported_creation_code"],
)
async def test_unsupported_post_grant_failure_keeps_issued_hold(
    setup, monkeypatch, error
):
    from vm_controller.creation_actuation import CreationActuator, CreationUnproven

    ctrl, api, authority, payload = setup
    original = CreationActuator.exact_previous

    async def fail(self, row, carrier):
        if authority.row["effects"]:
            if isinstance(error, ValueError):
                raise error
            raise CreationUnproven(error)
        return await original(self, row, carrier)

    monkeypatch.setattr(CreationActuator, "exact_previous", fail)
    assert (await ctrl._do_create_serialized(payload))["status"] == "creation_attention"
    assert api.writes == ["Lease"]
    assert authority.surrenders == []
    assert authority.row["effects"][0]["state"] == "issued"


@pytest.mark.asyncio
@pytest.mark.parametrize("site", ["carrier", "source"])
async def test_unsupported_verifier_code_keeps_issued_hold(setup, monkeypatch, site):
    from vm_controller import creation_actuation
    from vm_controller.creation_actuation import CreationUnproven
    from vm_controller.creation_sources import GoldenSources

    ctrl, api, authority, payload = setup
    if site == "carrier":
        original = creation_actuation.verify_creation_carrier

        def verify(*args, **kwargs):
            if authority.row["effects"]:
                raise CreationUnproven("unsupported_creation_code")
            return original(*args, **kwargs)

        monkeypatch.setattr(creation_actuation, "verify_creation_carrier", verify)
    else:
        original = GoldenSources.validate

        async def validate(self, row, source):
            if authority.row["effects"]:
                raise CreationUnproven("unsupported_creation_code")
            return await original(self, row, source)

        monkeypatch.setattr(GoldenSources, "validate", validate)
    assert (await ctrl._do_create_serialized(payload))["status"] == "creation_attention"
    assert api.writes == ["Lease"]
    assert authority.surrenders == []
    assert authority.row["effects"][0]["state"] == "issued"


@pytest.mark.asyncio
async def test_cancelled_post_grant_guard_keeps_issued_hold(setup, monkeypatch):
    from vm_controller.creation_actuation import CreationActuator

    ctrl, api, authority, payload = setup
    original = CreationActuator.exact_previous

    async def cancel(self, row, carrier):
        if authority.row["effects"]:
            raise asyncio.CancelledError
        return await original(self, row, carrier)

    monkeypatch.setattr(CreationActuator, "exact_previous", cancel)
    with pytest.raises(asyncio.CancelledError):
        await ctrl._do_create_serialized(payload)
    assert api.writes == ["Lease"]
    assert authority.surrenders == []
    assert authority.row["effects"][0]["state"] == "issued"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "final_state", ["valid", "changed_uid", "incomplete", "late_limit_range"]
)
async def test_resource_final_proof_after_grant_before_post(
    profiled_setup, monkeypatch, final_state
):
    """Only a successful selected proof lets the issued effect reach POST."""
    import json
    from tests.test_vm_resource_policy import whole_launcher_policy
    from tests.test_vm_resource_effect_targeted import proof_case

    policy = whole_launcher_policy()
    policy["policy"].update(shadowEnabled=True, enforcementEnabled=True)
    monkeypatch.setenv("VM_RESOURCE_ADMISSION_CONFIG", json.dumps(policy))
    ctrl, api, authority, payload = profiled_setup
    monkeypatch.setattr(settings, "VM_NAMESPACE", "workers")
    resolved = resolve_creation_configuration(ctrl, authority.row["request"])
    authority.row.update(resolved)
    payload.update(resolved["request"])
    payload["creation_retry"].update(
        {
            "request_digest": resolved["request_digest"],
            "controller_configuration_digest": resolved[
                "controller_configuration_digest"
            ],
        }
    )
    case = proof_case()
    resource = resolved["controller_configuration"]["resource_admission"]
    grant = {
        **case.grant,
        "version": 1,
        "id": str(uuid4()),
        "revision": 1,
        "cluster_id": resource["cluster_id"],
        "policy_digest": resource["policy_digest"],
        "vector": resource["host_mapping"]["vector"],
        "snapshot_id": str(uuid4()),
        "snapshot_digest": "sha256:" + "a" * 64,
    }
    case.grant.update(grant)
    case.controller.resource_inventory_collector.cluster_id = grant["cluster_id"]
    case.controller.resource_inventory_collector.policy_digest = grant["policy_digest"]
    case.objects["storage_class"]["metadata"]["name"] = resource["template_profile"][
        "storage_class"
    ]
    snapshot = await case.controller.resource_inventory_collector.collect_effect_proof(
        node_name=grant["node_name"],
        storage_class_name=resource["template_profile"]["storage_class"],
    )
    final_snapshot = deepcopy(snapshot)
    if final_state == "changed_uid":
        final_snapshot["nodes"][0]["uid"] = str(uuid4())
    if final_state == "late_limit_range":
        case.objects["limitranges"].append(
            {
                "metadata": {
                    "uid": str(uuid4()),
                    "name": "new-limit",
                    "namespace": "workers",
                },
            }
        )
    final_collect = (
        case.controller.resource_inventory_collector.collect_effect_proof
        if final_state == "late_limit_range"
        else AsyncMock(
            side_effect=TimeoutError("selected read timed out")
            if final_state == "incomplete"
            else None,
            return_value=final_snapshot,
        )
    )
    collector = SimpleNamespace(
        collect=AsyncMock(return_value=snapshot),
        collect_effect_proof=final_collect,
    )
    ctrl.resource_inventory_collector = collector
    authority.reservation["resource_grant"] = grant

    result = await ctrl._do_create_serialized(payload)

    assert result["status"] == "creation_pending", (
        result,
        api.writes,
        authority.row["effects"],
    )
    assert [effect["state"] for effect in authority.row["effects"]] == [
        "observed" if final_state == "valid" else "rejected"
    ]
    assert api.writes == (
        ["Lease", "DataVolume"] if final_state == "valid" else ["Lease"]
    )
    collector.collect.assert_awaited_once()
    if final_state == "late_limit_range":
        assert [kind for kind, _ in case.calls].count("limitranges") == 2
    else:
        collector.collect_effect_proof.assert_awaited_once()
    if final_state != "valid":
        reason = (
            "resource_inventory_unavailable"
            if final_state == "incomplete"
            else "resource_node_changed"
        )
        assert authority.row["effects"][0]["evidence"] == {
            "outcome": "not_attempted",
            "reason": reason,
        }
        assert len(authority.surrenders) == 1
        assert authority.surrenders[0]["reason"] == reason


def test_authenticated_configuration_resolves_genuine_thread_owner(setup):
    ctrl, _, authority, _ = setup
    request = {
        **authority.row["request"],
        "job_id": str(uuid4()),
        "entity_type": "thread",
    }
    resolved = resolve_creation_configuration(ctrl, request)
    assert resolved["request"]["entity_type"] == "thread"
    assert resolved["request"]["job_id"] == request["job_id"]


@pytest.mark.asyncio
async def test_protocol_authority_denial_performs_no_job_effect(setup):
    ctrl, api, authority, payload = setup
    authority.deny = True
    result = await ctrl._do_create_serialized(payload)
    assert result["status"] == "creation_pending"
    assert api.writes == []


@pytest.mark.asyncio
async def test_malformed_creation_request_has_no_unverified_scope_marker(setup, caplog):
    caplog.set_level(logging.INFO, logger="vm_controller.creation_actuation")
    ctrl, api, _, payload = setup
    malformed = deepcopy(payload)
    malformed["job_id"] = "token=private-auth-value"

    result = await ctrl._do_create_serialized(malformed)

    assert result["status"] == "creation_attention"
    assert api.writes == []
    markers = creation_invocation_markers(caplog)
    assert [row["phase"] for row in markers] == ["entry", "complete"]
    assert markers[0]["invocation_id"] == markers[1]["invocation_id"]
    assert "token=private-auth-value" not in caplog.text


@pytest.mark.asyncio
async def test_creation_marker_logger_failure_does_not_change_created_result_or_writes(
    setup, monkeypatch
):
    ctrl, api, authority, payload = setup
    logger = logging.getLogger("vm_controller.creation_actuation")
    attempted = 0

    def fail_marker(*_args, **_kwargs):
        nonlocal attempted
        attempted += 1
        raise RuntimeError("marker logger unavailable")

    monkeypatch.setattr(logger, "info", fail_marker)
    result = await poll_until_terminal(ctrl._do_create_serialized, payload)

    assert attempted > 0
    assert result["status"] == "created"
    assert api.writes == ["Lease", "DataVolume", "Secret", "VirtualMachine"]
    assert authority.settled


@pytest.mark.asyncio
async def test_creation_invocation_cancellation_keeps_cancelled_error_and_safe_completion(
    setup, monkeypatch, caplog
):
    from vm_controller.creation_actuation import CreationActuator

    caplog.set_level(logging.INFO, logger="vm_controller.creation_actuation")
    ctrl, api, _, payload = setup
    actuator = CreationActuator(ctrl)

    async def cancelled_authority(*_args, **_kwargs):
        raise asyncio.CancelledError("token=private-auth-value")

    monkeypatch.setattr(actuator, "authority", cancelled_authority)
    with pytest.raises(asyncio.CancelledError):
        await actuator.run(payload)
    assert api.writes == []
    markers = creation_invocation_markers(caplog)
    assert [row["phase"] for row in markers] == ["entry", "complete"]
    assert markers[-1]["outcome"] == "raised"
    assert markers[-1]["exception_family"] == "cancelled"
    assert "private-auth-value" not in caplog.text


@pytest.mark.asyncio
async def test_carrier_invocation_exception_preserves_type_without_unverified_scope(
    setup, caplog
):
    from vm_controller.creation_actuation import reconcile_creation_carrier

    caplog.set_level(logging.INFO, logger="vm_controller.creation_actuation")
    ctrl, api, _, _ = setup
    with pytest.raises(KeyError):
        await reconcile_creation_carrier(ctrl, {})
    assert api.writes == []
    markers = creation_invocation_markers(caplog)
    assert [row["phase"] for row in markers] == ["entry", "complete"]
    assert markers[-1]["exception_family"] == "key_error"
    assert "scope" not in {row["phase"] for row in markers}


@pytest.mark.asyncio
async def test_new_disk_secret_vm_each_have_one_durable_effect(setup, caplog):
    caplog.set_level(logging.INFO, logger="vm_controller.creation_actuation")
    ctrl, api, authority, payload = setup
    first = await ctrl._do_create_serialized(payload)
    assert first["status"] == "creation_pending"
    assert api.writes == ["Lease", "DataVolume"]
    assert [effect["state"] for effect in authority.row["effects"]] == ["observed"]
    second = await ctrl._do_create_serialized(payload)
    assert second["status"] == "creation_pending"
    assert api.writes == ["Lease", "DataVolume", "Secret"]
    assert [effect["state"] for effect in authority.row["effects"]] == [
        "observed",
        "observed",
    ]
    result = await ctrl._do_create_serialized(payload)
    assert result["status"] == "created"
    assert api.writes == ["Lease", "DataVolume", "Secret", "VirtualMachine"]
    assert authority.settled
    assert [x["state"] for x in authority.row["effects"]] == ["observed"] * 3
    markers = creation_invocation_markers(caplog)
    entries = [
        row for row in markers if row["phase"] == "entry" and row["path"] == "create"
    ]
    scopes = [
        row for row in markers if row["phase"] == "scope" and row["path"] == "create"
    ]
    completed = [
        row for row in markers if row["phase"] == "complete" and row["path"] == "create"
    ]
    assert len(entries) == len(scopes) == len(completed) == 3
    assert len({row["invocation_id"] for row in entries}) == 3
    assert {row["invocation_id"] for row in entries} == {
        row["invocation_id"] for row in completed
    }
    assert all(
        row["request_id"] == payload["creation_retry"]["request_id"] for row in scopes
    )
    assert all(
        row["provision_generation"] == payload["provision_generation"] for row in scopes
    )
    assert all(
        row["logical_vm_name"] == "agent-vm-" + payload["job_id"] for row in scopes
    )
    vm_effect = authority.row["effects"][-1]["carrier_intent"]
    assert any(
        row["phase"] == "effect"
        and row["effect_kind"] == "vm"
        and row["effect_nonce"] == vm_effect["effect_nonce"]
        for row in markers
    )
    assert completed[-1]["outcome"] == "created"
    assert completed[-1]["vm_uid"] == result["vm_uid"]
    assert "private-host-key" not in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize("lock_kind", ["owner", "capacity"])
async def test_busy_create_lock_returns_authenticated_pending_without_grant(
    setup,
    monkeypatch,
    lock_kind,
):
    ctrl, api, authority, payload = setup
    monkeypatch.setattr(settings, "CREATION_LOCK_WAIT_SECONDS", 0.01, raising=False)
    lock = (
        ctrl._lifecycle_lock_for(payload["job_id"])
        if lock_kind == "owner"
        else asyncio.Lock()
    )
    if lock_kind == "capacity":
        ctrl._capacity_lock = lock
    await lock.acquire()
    try:
        result = await asyncio.wait_for(ctrl._do_create(payload), timeout=1)
        assert result == {
            "job_id": payload["job_id"],
            "provision_generation": payload["provision_generation"],
            "status": "creation_pending",
            "reason": "creation_observation_pending",
        }
        assert api.writes == []
        assert authority.row["effects"] == []
        changed = deepcopy(payload)
        changed["creation_retry"]["request_digest"] = "sha256:" + "b" * 64
        refused = await asyncio.wait_for(ctrl._do_create(changed), timeout=1)
        assert refused["status"] == "creation_attention"
        assert api.writes == []
    finally:
        lock.release()


@pytest.mark.asyncio
async def test_profile_only_v1_reaches_first_vm_effect_with_ordinary_resolver(
    profiled_setup,
):
    from shared.vm_network_profile import NETWORK_DATA

    ctrl, api, authority, payload = profiled_setup
    resolved = resolve_creation_configuration(ctrl, authority.row["request"])
    assert resolved["controller_configuration"]["version"] == 1
    assert "resource_admission" not in resolved["controller_configuration"]

    result = await poll_until_terminal(ctrl._do_create_serialized, payload)

    assert result["status"] == "created", (
        api.writes,
        [effect["state"] for effect in authority.row["effects"]],
        result,
    )
    assert api.writes == ["Lease", "DataVolume", "Secret", "VirtualMachine"]
    cloud = next(
        volume["cloudInitNoCloud"]
        for volume in api.read("VirtualMachine", "agent-vm-" + payload["job_id"])[
            "spec"
        ]["template"]["spec"]["volumes"]
        if "cloudInitNoCloud" in volume
    )
    assert cloud["networkData"] == NETWORK_DATA


@pytest.mark.asyncio
@pytest.mark.parametrize("mutation", ["missing", "changed"])
async def test_profile_only_refuses_bad_network_data_before_vm_post(
    profiled_setup, mutation
):
    ctrl, api, authority, payload = profiled_setup
    original = ctrl.render_template

    def changed_render(*args):
        manifest = original(*args)
        cloud = next(
            volume["cloudInitNoCloud"]
            for volume in manifest["spec"]["template"]["spec"]["volumes"]
            if "cloudInitNoCloud" in volume
        )
        if mutation == "missing":
            cloud.pop("networkData")
        else:
            cloud["networkData"] = cloud["networkData"].replace("enp1s0", "eth0")
        return manifest

    ctrl.render_template = changed_render
    result = await poll_until_terminal(ctrl._do_create_serialized, payload)
    assert result["status"] == "creation_attention"
    assert api.writes == ["Lease", "DataVolume", "Secret"]
    assert [
        effect["carrier_intent"]["effect_kind"] for effect in authority.row["effects"]
    ] == ["rootdisk", "cloud_init"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "field",
    ["policy", "missing_configuration", "image", "request", "template", "effect"],
)
async def test_profile_only_refuses_identity_drift_before_vm_post(
    profiled_setup, field, monkeypatch
):
    from vm_controller.creation_actuation import CreationActuator

    ctrl, api, authority, payload = profiled_setup
    if field == "policy":
        authority.row["controller_configuration"]["network_profile_policy"]["image"] = (
            "registry.example/other@sha256:" + "b" * 64
        )
    elif field == "missing_configuration":
        authority.row.pop("controller_configuration")
    elif field == "image":
        payload["vm_image"] = "registry.example/other@sha256:" + "b" * 64
    elif field == "request":
        payload["disk_size"] = "64Gi"
    elif field == "template":
        ctrl.template_text += "\n# changed"
    else:
        original = CreationActuator.body

        async def changed_body(self, row, values):
            body = await original(self, row, values)
            if values["effect_kind"] == "vm":
                body["metadata"]["annotations"]["srw.io/vm-create-effect-nonce"] = str(
                    uuid4()
                )
            return body

        monkeypatch.setattr(CreationActuator, "body", changed_body)
    result = await poll_until_terminal(ctrl._do_create_serialized, payload)
    assert result["status"] == "creation_attention"
    assert "VirtualMachine" not in api.writes
    assert not any(
        effect["carrier_intent"]["effect_kind"] == "vm"
        for effect in authority.row["effects"]
    )


@pytest.mark.asyncio
async def test_creation_attention_logs_only_allowlisted_reason_code(
    setup, monkeypatch, caplog
):
    from vm_controller.creation_actuation import CreationActuator, CreationUnproven

    ctrl, _api, _authority, payload = setup
    actuator = CreationActuator(ctrl)

    async def recognized(_payload):
        raise CreationUnproven("creation_network_profile_unproven")

    monkeypatch.setattr(actuator, "_run", recognized)
    result = await actuator.run(payload)
    assert result["status"] == "creation_attention"
    assert result["reason"] == "creation_evidence_unproven"
    assert "creation_network_profile_unproven" in caplog.text

    # What is wrong with the disk is what the owner has to know.
    for code in ("retained_disk_changed", "disk_unusable"):

        async def refused(_payload, code=code):
            raise CreationUnproven(code)

        monkeypatch.setattr(actuator, "_run", refused)
        result = await actuator.run(payload)
        assert result["status"] == "creation_attention"
        assert result["reason"] == code

    caplog.clear()

    async def unknown(_payload):
        raise CreationUnproven("token=private-auth-value")

    monkeypatch.setattr(actuator, "_run", unknown)
    result = await actuator.run(payload)
    assert result["reason"] == "creation_evidence_unproven"
    assert "token=private-auth-value" not in caplog.text
    assert "creation_network_profile_unproven" not in caplog.text

    caplog.clear()

    async def arbitrary(_payload):
        raise ValueError("https://private.example/?token=private-auth-value")

    monkeypatch.setattr(actuator, "_run", arbitrary)
    result = await actuator.run(payload)
    assert result["reason"] == "creation_evidence_unproven"
    assert "private-auth-value" not in caplog.text

    async def malformed(_payload):
        raise CreationUnproven({"token": "private-auth-value"})

    monkeypatch.setattr(actuator, "_run", malformed)
    result = await actuator.run(payload)
    assert result["reason"] == "creation_evidence_unproven"
    assert "private-auth-value" not in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("failure_at", "error", "stage", "family"),
    [
        (
            "publish",
            ValueError("token=private-auth-value"),
            "vm_carrier_publish",
            "value_error",
        ),
        (
            "previous",
            KeyError("token=private-auth-value"),
            "vm_postpublish_previous",
            "key_error",
        ),
        (
            "disk",
            TypeError("token=private-auth-value"),
            "vm_postpublish_disk",
            "type_error",
        ),
        (
            "absent",
            ValueError("token=private-auth-value"),
            "vm_postpublish_absence",
            "value_error",
        ),
        ("body", TypeError("token=private-auth-value"), "vm_render_body", "type_error"),
        (
            "manifest",
            ValueError("token=private-auth-value"),
            "vm_final_manifest",
            "value_error",
        ),
        ("grant", KeyError("token=private-auth-value"), "vm_begin_effect", "key_error"),
    ],
)
async def test_vm_creation_run_logs_closed_stage_and_family_without_secret_or_grant(
    profiled_setup,
    monkeypatch,
    caplog,
    failure_at,
    error,
    stage,
    family,
):
    from vm_controller.creation_actuation import CreationActuator

    caplog.set_level(logging.INFO, logger="vm_controller.creation_actuation")
    ctrl, api, authority, payload = profiled_setup
    actuator = CreationActuator(ctrl)
    original_publish = CreationActuator.publish
    original_previous = CreationActuator.exact_previous
    original_disk = CreationActuator.disk
    original_absent = CreationActuator.require_vm_absent
    original_body = CreationActuator.body
    original_authority = actuator.authority
    postpublish_previous_complete = False

    def vm_carrier_exists():
        name = "srw-cleanup-" + authority.row["creation_admission_id"].replace("-", "")
        lease = api.objects.get(("Lease", name))
        return (
            lease is not None
            and verify_creation_carrier(
                lease,
                secret=SECRET,
            )["effect_kind"]
            == "vm"
        )

    async def publish(self, values, prior=None):
        nonlocal postpublish_previous_complete
        if failure_at == "publish" and values["effect_kind"] == "vm":
            raise error
        if values["effect_kind"] == "vm":
            postpublish_previous_complete = False
        return await original_publish(self, values, prior=prior)

    async def previous(self, row, lease):
        nonlocal postpublish_previous_complete
        if failure_at == "previous" and vm_carrier_exists():
            raise error
        result = await original_previous(self, row, lease)
        if vm_carrier_exists():
            postpublish_previous_complete = True
        return result

    async def disk(self, row, *, expected=None, require_attachment=True):
        if failure_at == "disk" and postpublish_previous_complete:
            raise error
        return await original_disk(
            self,
            row,
            expected=expected,
            require_attachment=require_attachment,
        )

    async def absent(self, row):
        if failure_at == "absent" and vm_carrier_exists():
            raise error
        return await original_absent(self, row)

    async def body(self, row, values):
        if failure_at == "body" and values["effect_kind"] == "vm":
            raise error
        return await original_body(self, row, values)

    async def authority_call(method, **values):
        if failure_at == "grant" and method == "begin-effect" and vm_carrier_exists():
            raise error
        return await original_authority(method, **values)

    monkeypatch.setattr(CreationActuator, "publish", publish)
    monkeypatch.setattr(CreationActuator, "exact_previous", previous)
    monkeypatch.setattr(CreationActuator, "disk", disk)
    monkeypatch.setattr(CreationActuator, "require_vm_absent", absent)
    monkeypatch.setattr(CreationActuator, "body", body)
    monkeypatch.setattr(actuator, "authority", authority_call)
    if failure_at == "manifest":

        def reject_manifest(*_args, **_kwargs):
            raise error

        monkeypatch.setattr(
            "shared.vm_resource_manifest.validate_final_vm_manifest",
            reject_manifest,
        )

    result = await poll_until_terminal(actuator.run, payload)

    assert result["status"] == "creation_attention"
    assert result["reason"] == "creation_evidence_unproven"
    assert api.writes == ["Lease", "DataVolume", "Secret"]
    assert [
        effect["carrier_intent"]["effect_kind"] for effect in authority.row["effects"]
    ] == [
        "rootdisk",
        "cloud_init",
    ]
    messages = [
        record.getMessage()
        for record in caplog.records
        if record.name == "vm_controller.creation_actuation"
        and record.getMessage().startswith("VM creation evidence refusal:")
    ]
    assert len(messages) == 1
    assert f"stage={stage}" in messages[0]
    assert f"family={family}" in messages[0]
    assert "location=creation_actuation._run:" in messages[0]
    assert "private-auth-value" not in caplog.text


@pytest.mark.asyncio
async def test_creation_source_validation_refusal_has_closed_stage_without_grant(
    profiled_setup,
    monkeypatch,
    caplog,
):
    from vm_controller.creation_actuation import CreationActuator
    from vm_controller.creation_sources import GoldenSources

    caplog.set_level(logging.INFO, logger="vm_controller.creation_actuation")
    ctrl, api, authority, payload = profiled_setup

    async def reject_source(self, row, source):
        raise KeyError("token=private-auth-value")

    monkeypatch.setattr(GoldenSources, "validate", reject_source)
    result = await CreationActuator(ctrl).run(payload)

    assert result["status"] == "creation_attention"
    assert result["reason"] == "creation_evidence_unproven"
    assert api.writes == ["Lease"]
    assert authority.row["effects"] == []
    messages = [
        record.getMessage()
        for record in caplog.records
        if record.name == "vm_controller.creation_actuation"
        and record.getMessage().startswith("VM creation evidence refusal:")
    ]
    assert len(messages) == 1
    assert "stage=rootdisk_source_validate" in messages[0]
    assert "family=key_error" in messages[0]
    assert "location=creation_actuation._run:" in messages[0]
    assert "private-auth-value" not in caplog.text


@pytest.mark.asyncio
async def test_creation_run_stages_are_isolated_across_concurrent_invocations(
    profiled_setup,
    monkeypatch,
    caplog,
):
    from vm_controller.creation_actuation import CreationActuator

    ctrl, api, authority, payload = profiled_setup
    actuator = CreationActuator(ctrl)
    caplog.set_level(logging.INFO, logger="vm_controller.creation_actuation")
    original_body = CreationActuator.body

    async def seed_previous_effects(self, row, values):
        if values["effect_kind"] == "vm":
            raise ValueError("seed-only refusal")
        return await original_body(self, row, values)

    monkeypatch.setattr(CreationActuator, "body", seed_previous_effects)
    assert (await poll_until_terminal(actuator.run, payload))[
        "status"
    ] == "creation_attention"
    assert len(authority.row["effects"]) == 2
    caplog.clear()
    entered_body = asyncio.Event()
    release_body = asyncio.Event()
    original_authority = actuator.authority

    async def concurrent_body(self, row, values):
        if (
            values["effect_kind"] == "vm"
            and asyncio.current_task().get_name() == "body-task"
        ):
            entered_body.set()
            await release_body.wait()
            raise ValueError("token=private-auth-value")
        return await original_body(self, row, values)

    async def concurrent_authority(method, **values):
        if (
            method == "begin-effect"
            and asyncio.current_task().get_name() == "grant-task"
        ):
            release_body.set()
            raise TypeError("token=private-auth-value")
        return await original_authority(method, **values)

    monkeypatch.setattr(CreationActuator, "body", concurrent_body)
    monkeypatch.setattr(actuator, "authority", concurrent_authority)
    body_task = asyncio.create_task(actuator.run(payload), name="body-task")
    await asyncio.wait_for(entered_body.wait(), timeout=5)
    grant_task = asyncio.create_task(actuator.run(payload), name="grant-task")
    results = await asyncio.wait_for(asyncio.gather(body_task, grant_task), timeout=5)

    assert [result["status"] for result in results] == [
        "creation_attention",
        "creation_attention",
    ]
    messages = [
        record.getMessage()
        for record in caplog.records
        if record.name == "vm_controller.creation_actuation"
        and record.getMessage().startswith("VM creation evidence refusal:")
    ]
    assert len(messages) == 2
    assert any(
        "stage=vm_render_body" in message and "family=value_error" in message
        for message in messages
    )
    assert any(
        "stage=vm_begin_effect" in message and "family=type_error" in message
        for message in messages
    )
    assert "private-auth-value" not in caplog.text
    assert api.writes == ["Lease", "DataVolume", "Secret"]
    assert len(authority.row["effects"]) == 2
    entries = [
        row
        for row in creation_invocation_markers(caplog)
        if row["phase"] == "entry" and row["path"] == "create"
    ]
    assert len(entries) == 2
    assert entries[0]["invocation_id"] != entries[1]["invocation_id"]


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["DataVolume", "Secret", "VirtualMachine"])
async def test_lost_api_reply_replays_only_observation(setup, kind):
    ctrl, api, authority, payload = setup
    api.lost.add(kind)
    result = await poll_until_terminal(ctrl._do_create_serialized, payload, limit=5)
    assert result["status"] == "created"
    assert api.writes.count(kind) == 1
    assert authority.settled
    assert (
        api.read("Secret", "agent-vm-" + payload["job_id"] + "-cloudinit")[
            "stringData"
        ]["userdata"]
        == "private-host-key"
    )


@pytest.mark.asyncio
async def test_lost_grant_never_creates_from_absence(setup):
    ctrl, api, authority, payload = setup
    authority.lost_grant = True
    await ctrl._do_create_serialized(payload)
    result = await ctrl._do_create_serialized(payload)
    assert result["status"] == "creation_pending"
    assert api.writes == ["Lease"]
    assert authority.surrenders == []


@pytest.mark.asyncio
async def test_completed_source_missing_vm_never_recreates(setup):
    ctrl, api, authority, payload = setup
    assert (await poll_until_terminal(ctrl._do_create_serialized, payload))[
        "status"
    ] == "created"
    del api.objects["VirtualMachine", "agent-vm-" + payload["job_id"]]
    writes = list(api.writes)
    result = await ctrl._do_create_serialized(payload)
    assert result["status"] == "creation_attention"
    assert api.writes == writes


@pytest.mark.asyncio
async def test_current_configuration_drift_cannot_start_effect(setup, monkeypatch):
    ctrl, api, authority, payload = setup
    monkeypatch.setattr(settings, "VM_STORAGE_CLASS", "changed")
    result = await ctrl._do_create_serialized(payload)
    assert result["status"] == "creation_attention"
    assert api.writes == []


@pytest.mark.asyncio
async def test_legacy_configuration_without_floor_replays_exact_projection(setup):
    ctrl, api, authority, payload = setup
    legacy = deepcopy(authority.row["controller_configuration"])
    legacy.pop("disk_size_floor")
    digest = canonical_configuration_digest(legacy)
    authority.row["controller_configuration"] = legacy
    authority.row["controller_configuration_digest"] = digest
    payload["creation_retry"]["controller_configuration_digest"] = digest

    result = await poll_until_terminal(ctrl._do_create_serialized, payload)

    assert result["status"] == "created"
    assert api.writes == ["Lease", "DataVolume", "Secret", "VirtualMachine"]


@pytest.mark.asyncio
@pytest.mark.parametrize("mutation", ["storage_class", "digest"])
async def test_legacy_projection_refuses_changed_configuration(
    setup, monkeypatch, mutation
):
    ctrl, api, authority, payload = setup
    legacy = deepcopy(authority.row["controller_configuration"])
    legacy.pop("disk_size_floor")
    digest = canonical_configuration_digest(legacy)
    authority.row["controller_configuration"] = legacy
    authority.row["controller_configuration_digest"] = digest
    payload["creation_retry"]["controller_configuration_digest"] = digest
    if mutation == "storage_class":
        monkeypatch.setattr(settings, "VM_STORAGE_CLASS", "changed")
    else:
        legacy["storage_class"] = "forged"

    result = await ctrl._do_create_serialized(payload)

    assert result["status"] == "creation_attention"
    assert api.writes == []


@pytest.mark.asyncio
async def test_two_controller_handlers_share_one_stage_nonce(setup):
    import asyncio

    ctrl, api, authority, payload = setup
    await asyncio.gather(
        ctrl._do_create_serialized(payload), ctrl._do_create_serialized(payload)
    )
    # An observer may stop while its winning peer is still in flight.
    await poll_until_terminal(ctrl._do_create_serialized, payload)
    assert api.writes.count("DataVolume") == 1
    assert api.writes.count("Secret") == 1
    assert api.writes.count("VirtualMachine") == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("lost", [None, "import", "clone"])
async def test_exact_late_vm_adoption_survives_cancel_and_configuration_drift(
    setup, monkeypatch, lost
):
    ctrl, api, authority, payload = setup
    api.lost.add("VirtualMachine")
    for _ in range(3):
        await ctrl._do_create_serialized(payload)
    if lost:
        # The cancel needs the VM, to end it, and not the volume.
        name = "agent-vm-" + payload["job_id"] + "-rootdisk"
        volume_is(api, name, "Lost", source=lost)
    authority.row["state"] = "cancel_requested"
    authority.deny = True
    monkeypatch.setattr(settings, "VM_STORAGE_CLASS", "changed")
    result = await ctrl._do_create_serialized(payload)
    assert result["status"] == "created"
    assert api.writes.count("VirtualMachine") == 1
    assert authority.settled


@pytest.mark.asyncio
async def test_disk_replacement_after_grant_refuses_vm_api_write(setup):
    ctrl, api, authority, payload = setup
    original = authority.call

    async def replace_after_grant(path, body, *, operation):
        result = await original(path, body, operation=operation)
        if (
            path.endswith("begin-effect")
            and verify_creation_carrier(body["carrier"], secret=SECRET)["effect_kind"]
            == "vm"
        ):
            api.objects[
                "PersistentVolumeClaim", "agent-vm-" + payload["job_id"] + "-rootdisk"
            ]["metadata"]["uid"] = str(uuid4())
        return result

    ctrl._workspace_cleanup_authority_request = replace_after_grant
    result = await poll_until_terminal(ctrl._do_create_serialized, payload)
    assert result["status"] == "creation_attention"
    assert "VirtualMachine" not in api.writes
    assert authority.row["effects"][-1]["state"] == "rejected"
    assert authority.row["effects"][-1]["evidence"] == {
        "outcome": "not_attempted",
        "reason": "retained_disk_changed",
    }


@pytest.mark.asyncio
async def test_recovery_pin_refuses_next_stage_before_secret_write(setup):
    ctrl, api, authority, payload = setup
    api.lost.add("DataVolume")
    await ctrl._do_create_serialized(payload)
    pvc = api.read(
        "PersistentVolumeClaim", "agent-vm-" + payload["job_id"] + "-rootdisk"
    )
    ctrl._active_recovery_pins.return_value = ({"pvc_uid": pvc["metadata"]["uid"]},)
    result = await ctrl._do_create_serialized(payload)
    assert result["status"] == "creation_attention"
    assert "Secret" not in api.writes


@pytest.mark.asyncio
async def test_protocol_objects_retain_a2_disk_observation_associations(setup):
    from vm_controller.provisioning_observation import build_provisioning_observation

    ctrl, api, authority, payload = setup
    assert (await poll_until_terminal(ctrl._do_create_serialized, payload))[
        "status"
    ] == "created"
    name = "agent-vm-" + payload["job_id"]
    observed = build_provisioning_observation(
        vm=api.read("VirtualMachine", name),
        vmi=None,
        datavolume=api.read("DataVolume", name + "-rootdisk"),
        pvc=api.read("PersistentVolumeClaim", name + "-rootdisk"),
        namespace=settings.VM_NAMESPACE,
        owner_kind="job",
        owner_id=payload["job_id"],
        generation=payload["provision_generation"],
        rootdisk_name=name + "-rootdisk",
        rootdisk_owner_kind="job",
        rootdisk_owner_id=payload["job_id"],
    )
    assert observed["disk_mode"] == "clone"
    assert observed["rootdisk_dv_uid"] is not None
    assert observed["rootdisk_pvc_uid"] is not None


def on_a_kept_disk(setup, *, bound):
    """The creation is for a disk that is there; ``bound``: one of a workspace."""
    from shared.vm_workspace_storage import storage_labels, storage_name

    ctrl, api, authority, payload = setup
    job = payload["job_id"]
    name = "agent-vm-" + job + "-rootdisk"
    pvc_uid = str(uuid4())
    binding = None
    labels = {"srw.io/owner-kind": "job", "srw.io/owner-id": job}
    if bound:
        ctrl.k8s_client.list_namespaced_custom_object = lambda **kw: {
            "items": [
                deepcopy(obj)
                for (kind, _), obj in api.objects.items()
                if kind
                == {
                    "virtualmachines": "VirtualMachine",
                    "virtualmachineinstances": "VirtualMachineInstance",
                }[kw["plural"]]
            ]
        }
        ctrl.core_api.list_namespaced_pod = lambda **kw: SimpleNamespace(items=[])
        binding = {
            "uid": str(uuid4()),
            "owner_id": job,
            "owner_kind": "job",
            "generation": 2,
            "pvc_uid": pvc_uid,
        }
        name = storage_name(binding)
        labels.update(storage_labels(binding, job))
        api.objects["Lease", name] = {
            "apiVersion": "coordination.k8s.io/v1",
            "kind": "Lease",
            "metadata": {
                "name": name,
                "uid": str(uuid4()),
                "resourceVersion": "1",
                "namespace": settings.VM_NAMESPACE,
                "labels": storage_labels(binding, job),
            },
        }
        request = {k: v for k, v in payload.items() if k != "creation_retry"}
        request["workspace_storage"] = binding
        resolved = resolve_creation_configuration(ctrl, request)
        authority.row.update(resolved)
        payload.update(resolved["request"])
        payload["creation_retry"].update(
            {
                key: resolved[key]
                for key in ("request_digest", "controller_configuration_digest")
            }
        )
    dv_uid = str(uuid4())
    metadata = {
        "name": name,
        "namespace": settings.VM_NAMESPACE,
        "uid": dv_uid,
        "labels": labels,
    }
    api.objects["DataVolume", name] = {
        "apiVersion": "cdi.kubevirt.io/v1beta1",
        "kind": "DataVolume",
        "metadata": metadata,
        "status": {"phase": "Succeeded"},
    }
    api.objects["PersistentVolumeClaim", name] = {
        "apiVersion": "v1",
        "kind": "PersistentVolumeClaim",
        "metadata": {
            **deepcopy(metadata),
            "uid": pvc_uid,
            "ownerReferences": [
                {"kind": "DataVolume", "uid": dv_uid, "controller": True}
            ],
        },
    }
    authority.row["expected_pvc_uid"] = pvc_uid
    return name, dv_uid, pvc_uid


@pytest.mark.asyncio
@pytest.mark.parametrize("bound", [False, True])
@pytest.mark.parametrize("golden_enabled", [False, True])
async def test_retained_exact_disk_reuses_same_permit_without_dv_write(
    setup, bound, golden_enabled, monkeypatch
):
    ctrl, api, authority, payload = setup
    monkeypatch.setattr(settings, "VM_GOLDEN_IMAGE_ENABLED", golden_enabled)
    resolved = resolve_creation_configuration(ctrl, authority.row["request"])
    authority.row.update(resolved)
    payload["creation_retry"]["controller_configuration_digest"] = resolved[
        "controller_configuration_digest"
    ]
    _, dv_uid, pvc_uid = on_a_kept_disk(setup, bound=bound)
    result = await poll_until_terminal(ctrl._do_create_serialized, payload)
    assert result["status"] == "created"
    assert "DataVolume" not in api.writes
    assert result["rootdisk_pvc_uid"] == pvc_uid
    assert authority.row["effects"][1 if bound else 0]["evidence"]["uid"] == dv_uid


def volume_is(api, name, state, *, source="import"):
    """What Kubernetes and CDI write when a volume is gone, and back again.

    The DataVolume of an imported disk stays ``Succeeded``; that of a clone
    follows its claim (CDI, ``ReconcilerBase.updateStatus``).
    """
    lost = state == "Lost"
    api.objects["PersistentVolumeClaim", name]["status"] = {"phase": state}
    api.objects["DataVolume", name]["status"] = {
        "phase": "Failed" if lost and source == "clone" else "Succeeded"
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("bound", [False, True], ids=["own disk", "workspace"])
@pytest.mark.parametrize("source", ["import", "clone"])
async def test_a_lost_volume_refuses_the_creation_until_it_is_back(
    setup, caplog, bound, source
):
    from vm_controller.creation_actuation import CreationActuator

    ctrl, api, authority, payload = setup
    name, dv_uid, pvc_uid = on_a_kept_disk(setup, bound=bound)
    volume_is(api, name, "Lost", source=source)
    before = deepcopy(api.objects)
    authorized = []
    call = ctrl._workspace_cleanup_authority_request

    async def authority_call(path, body, *, operation):
        authorized.append(path.rsplit("/", 1)[1])
        return await call(path, body, operation=operation)

    ctrl._workspace_cleanup_authority_request = authority_call
    for _ in range(2):
        result = await CreationActuator(ctrl).run(payload)
        assert (result["status"], result["reason"]) == (
            "creation_attention",
            "disk_unusable",
        )
    # Not even a permission was asked for.
    assert set(authorized) == {"inspect"}
    assert (api.writes, api.objects, authority.row["effects"]) == ([], before, [])
    assert "code=disk_unusable" in caplog.text

    # The operator brought the volume back.
    volume_is(api, name, "Bound", source=source)
    result = await poll_until_terminal(CreationActuator(ctrl).run, payload)
    assert result["status"] == "created", result
    assert result["rootdisk_pvc_uid"] == pvc_uid
    assert "DataVolume" not in api.writes
    assert api.read("DataVolume", name)["metadata"]["uid"] == dv_uid


@pytest.mark.asyncio
@pytest.mark.parametrize("phase", ["Bound", "Pending", "", None])
async def test_a_claim_that_is_not_lost_is_taken_over(setup, phase):
    ctrl, api, _, payload = setup
    name, _, pvc_uid = on_a_kept_disk(setup, bound=False)
    volume_is(api, name, phase)
    result = await poll_until_terminal(ctrl._do_create_serialized, payload)
    assert (result["status"], result["rootdisk_pvc_uid"]) == ("created", pvc_uid)


@pytest.mark.asyncio
@pytest.mark.parametrize("source", ["import", "clone"])
async def test_a_volume_lost_between_two_steps_stops_the_next_one(setup, source):
    ctrl, api, authority, payload = setup
    name = "agent-vm-" + payload["job_id"] + "-rootdisk"
    for _ in range(2):
        result = await ctrl._do_create_serialized(payload)
        assert result["status"] == "creation_pending"
    assert api.writes == ["Lease", "DataVolume", "Secret"]
    volume_is(api, name, "Lost", source=source)
    result = await ctrl._do_create_serialized(payload)
    assert result["reason"] == "disk_unusable"
    assert "VirtualMachine" not in api.writes
    volume_is(api, name, "Bound", source=source)
    result = await poll_until_terminal(ctrl._do_create_serialized, payload)
    assert result["status"] == "created"
    assert api.writes.count("DataVolume") == api.writes.count("Secret") == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("source", ["import", "clone"])
@pytest.mark.parametrize("since", ["authorize", "begin-effect"])
async def test_a_volume_lost_after_the_look_at_it_gets_no_vm(setup, source, since):
    """Between the look and the write: before the grant, and after it."""
    ctrl, api, authority, payload = setup
    name = "agent-vm-" + payload["job_id"] + "-rootdisk"
    for _ in range(2):
        await ctrl._do_create_serialized(payload)
    call = ctrl._workspace_cleanup_authority_request

    async def lost_meanwhile(path, body, *, operation):
        answer = await call(path, body, operation=operation)
        if path.endswith("/" + since):
            volume_is(api, name, "Lost", source=source)
        return answer

    ctrl._workspace_cleanup_authority_request = lost_meanwhile
    result = await ctrl._do_create_serialized(payload)
    assert api.writes == ["Lease", "DataVolume", "Secret"]
    latest = authority.row["effects"][-1]
    if since == "authorize":
        assert result["reason"] == "disk_unusable"
        assert latest["state"] == "observed"
    else:
        # PostgreSQL has a closed list of reasons for a grant that was not used.
        # This one lets the creation be tried again, and the next try says why.
        assert latest["evidence"] == {
            "outcome": "not_attempted",
            "reason": "resource_inventory_unavailable",
        }
        assert authority.row["state"] == "queued"
    ctrl._workspace_cleanup_authority_request = call
    result = await ctrl._do_create_serialized(payload)
    assert result["reason"] == "disk_unusable"

    volume_is(api, name, "Bound", source=source)
    result = await poll_until_terminal(ctrl._do_create_serialized, payload)
    assert result["status"] == "created"
    assert api.writes == ["Lease", "DataVolume", "Secret", "VirtualMachine"]


@pytest.mark.asyncio
async def test_a_vm_that_was_sent_on_a_lost_clone_waits_for_the_volume(setup):
    ctrl, api, authority, payload = setup
    name = "agent-vm-" + payload["job_id"] + "-rootdisk"
    api.lost.add("VirtualMachine")
    for _ in range(3):
        await ctrl._do_create_serialized(payload)
    volume_is(api, name, "Lost", source="clone")
    for _ in range(2):
        result = await ctrl._do_create_serialized(payload)
        assert (result["status"], result["reason"]) == (
            "creation_attention",
            "disk_unusable",
        )
    assert authority.row["effects"][-1]["state"] == "issued"

    volume_is(api, name, "Bound", source="clone")
    result = await ctrl._do_create_serialized(payload)
    assert result["status"] == "created"
    assert api.writes.count("VirtualMachine") == 1


@pytest.mark.asyncio
async def test_another_claim_is_not_named_as_the_lost_disk(setup):
    """An operator who brings this volume back does not bring back the disk."""
    ctrl, api, _, payload = setup
    name, _, _ = on_a_kept_disk(setup, bound=False)
    volume_is(api, name, "Lost")
    api.objects["PersistentVolumeClaim", name]["metadata"]["uid"] = str(uuid4())
    result = await ctrl._do_create_serialized(payload)
    assert result["reason"] == "retained_disk_changed"
    assert api.writes == []


@pytest.mark.asyncio
async def test_a_vm_made_on_a_kept_disk_does_not_take_it_along(setup):
    """A wake that failed gives its VM back and asks to keep the disk."""
    ctrl, api, authority, payload = setup
    job, name = payload["job_id"], "agent-vm-" + payload["job_id"]
    disk = {
        "name": name + "-rootdisk",
        "namespace": settings.VM_NAMESPACE,
        "labels": {"srw.io/owner-kind": "job", "srw.io/owner-id": job},
    }
    dv_uid, pvc_uid = str(uuid4()), str(uuid4())
    api.objects["DataVolume", disk["name"]] = {
        "apiVersion": "cdi.kubevirt.io/v1beta1",
        "kind": "DataVolume",
        "metadata": {**disk, "uid": dv_uid},
        "status": {"phase": "Succeeded"},
    }
    api.objects["PersistentVolumeClaim", disk["name"]] = {
        "apiVersion": "v1",
        "kind": "PersistentVolumeClaim",
        "metadata": {
            **disk,
            "uid": pvc_uid,
            "ownerReferences": [
                {"kind": "DataVolume", "uid": dv_uid, "controller": True}
            ],
        },
    }
    authority.row["expected_pvc_uid"] = pvc_uid
    result = await poll_until_terminal(ctrl._do_create_serialized, payload)
    assert result["status"] == "created"

    # What the controller then answers about exactly this VM.
    kinds = {
        "datavolumes": "DataVolume",
        "virtualmachines": "VirtualMachine",
        "virtualmachineinstances": "VirtualMachineInstance",
    }
    ctrl.k8s_client.get_namespaced_custom_object = lambda **kw: api.read(
        kinds[kw["plural"]], kw["name"]
    )
    ctrl.core_api.list_namespaced_pod = lambda **kw: SimpleNamespace(items=[])
    status = await ctrl._do_status(
        job, payload["provision_generation"], exact_absence=True
    )
    assert status["vm_uid"] == result["vm_uid"]
    assert status["rootdisk_pvc_uid"] == pvc_uid
    assert status["rootdisk_outlives_vm"] is True
    # Nor does the disk name the VM as its owner.
    assert api.objects["DataVolume", disk["name"]]["metadata"]["uid"] == dv_uid
    assert "ownerReferences" not in api.objects["DataVolume", disk["name"]]["metadata"]


@pytest.mark.asyncio
async def test_periodic_carrier_observer_adopts_after_lost_vm_reply_without_post(
    setup, caplog
):
    caplog.set_level(logging.INFO, logger="vm_controller.creation_actuation")
    from vm_controller.creation_actuation import (
        carrier_record,
        reconcile_creation_carrier,
    )

    ctrl, api, authority, payload = setup
    api.lost.add("VirtualMachine")
    for _ in range(3):
        await ctrl._do_create_serialized(payload)
    lease = api.read(
        "Lease",
        "srw-cleanup-" + authority.row["creation_admission_id"].replace("-", ""),
    )
    carrier = carrier_record(lease, secret=SECRET)
    writes = list(api.writes)
    await reconcile_creation_carrier(ctrl, carrier)
    await reconcile_creation_carrier(ctrl, carrier)
    assert authority.settled
    assert api.writes == writes
    carrier_entries = [
        row
        for row in creation_invocation_markers(caplog)
        if row["phase"] == "entry" and row["path"] == "carrier"
    ]
    assert len(carrier_entries) == 2
    assert carrier_entries[0]["invocation_id"] != carrier_entries[1]["invocation_id"]
    carrier_scopes = [
        row
        for row in creation_invocation_markers(caplog)
        if row["phase"] == "scope" and row["path"] == "carrier"
    ]
    assert len(carrier_scopes) == 2
    assert all(
        row["request_id"] == payload["creation_retry"]["request_id"]
        and row["logical_vm_name"] == "agent-vm-" + payload["job_id"]
        for row in carrier_scopes
    )
    vm_effect_nonce = authority.row["effects"][-1]["carrier_intent"]["effect_nonce"]
    carrier_effects = [
        row
        for row in creation_invocation_markers(caplog)
        if row["phase"] == "effect" and row["path"] == "carrier"
    ]
    assert len(carrier_effects) == 2
    assert all(row["effect_nonce"] == vm_effect_nonce for row in carrier_effects)


@pytest.mark.asyncio
async def test_lost_vm_reply_marks_winning_nonce_before_create_and_in_later_observer(
    setup, monkeypatch, caplog
):
    from vm_controller.creation_actuation import (
        carrier_record,
        reconcile_creation_carrier,
    )

    caplog.set_level(logging.INFO, logger="vm_controller.creation_actuation")
    ctrl, api, authority, payload = setup
    api.lost.add("VirtualMachine")
    original_create = api.create
    before_vm_send = []

    def record_before_create(body):
        if body["kind"] == "VirtualMachine":
            lease = api.read(
                "Lease",
                "srw-cleanup-"
                + authority.row["creation_admission_id"].replace("-", ""),
            )
            signed = verify_creation_carrier(lease, secret=SECRET)
            entries = [
                row
                for row in creation_invocation_markers(caplog)
                if row["path"] == "create" and row["phase"] == "entry"
            ]
            invocation_id = entries[-1]["invocation_id"]
            before_vm_send.append(
                {
                    "invocation_id": invocation_id,
                    "signed_nonce": signed["effect_nonce"],
                    "effect_markers": [
                        row
                        for row in creation_invocation_markers(caplog)
                        if row["invocation_id"] == invocation_id
                        and row["phase"] == "effect"
                    ],
                }
            )
        return original_create(body)

    monkeypatch.setattr(api, "create", record_before_create)
    for _ in range(3):
        assert (await ctrl._do_create_serialized(payload))[
            "status"
        ] == "creation_pending"
    assert api.writes.count("VirtualMachine") == 1
    assert len(before_vm_send) == 1
    issued = authority.row["effects"][-1]
    assert issued["state"] == "issued"
    assert issued["carrier_intent"]["effect_kind"] == "vm"
    assert before_vm_send[0]["signed_nonce"] == issued["carrier_intent"]["effect_nonce"]
    assert [row["effect_nonce"] for row in before_vm_send[0]["effect_markers"]] == [
        before_vm_send[0]["signed_nonce"]
    ]

    lease = api.read(
        "Lease",
        "srw-cleanup-" + authority.row["creation_admission_id"].replace("-", ""),
    )
    carrier = carrier_record(lease, secret=SECRET)
    await reconcile_creation_carrier(ctrl, carrier)
    assert authority.row["effects"][-1]["state"] == "observed"
    await reconcile_creation_carrier(ctrl, carrier)
    assert authority.settled
    assert api.writes.count("VirtualMachine") == 1
    observer_effects = [
        row
        for row in creation_invocation_markers(caplog)
        if row["path"] == "carrier" and row["phase"] == "effect"
    ]
    assert len(observer_effects) == 2
    assert all(
        row["effect_nonce"] == before_vm_send[0]["signed_nonce"]
        and row["invocation_id"] != before_vm_send[0]["invocation_id"]
        for row in observer_effects
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("refusal", ["denied_grant", "unvalidated_carrier"])
async def test_vm_effect_marker_requires_winning_grant_and_validated_carrier(
    setup, monkeypatch, caplog, refusal
):
    from vm_controller import creation_actuation

    caplog.set_level(logging.INFO, logger="vm_controller.creation_actuation")
    ctrl, api, authority, payload = setup
    for _ in range(2):
        assert (await ctrl._do_create_serialized(payload))[
            "status"
        ] == "creation_pending"
    assert api.writes == ["Lease", "DataVolume", "Secret"]
    caplog.clear()

    if refusal == "denied_grant":
        original_authority = ctrl._workspace_cleanup_authority_request

        async def deny_vm_grant(path, body, *, operation):
            if (
                path.endswith("begin-effect")
                and verify_creation_carrier(body["carrier"], secret=SECRET)[
                    "effect_kind"
                ]
                == "vm"
            ):
                return {"actuation_allowed": False}
            return await original_authority(path, body, operation=operation)

        ctrl._workspace_cleanup_authority_request = deny_vm_grant
    else:
        original_verify = creation_actuation.verify_creation_carrier

        def reject_unvalidated_carrier(*args, **kwargs):
            if authority.row["effects"][-1]["carrier_intent"]["effect_kind"] == "vm":
                raise ValueError("token=private-auth-value")
            return original_verify(*args, **kwargs)

        monkeypatch.setattr(
            creation_actuation, "verify_creation_carrier", reject_unvalidated_carrier
        )

    await ctrl._do_create_serialized(payload)
    assert api.writes == ["Lease", "DataVolume", "Secret"]
    assert not [
        row
        for row in creation_invocation_markers(caplog)
        if row["phase"] == "effect" and row["effect_kind"] == "vm"
    ]
    assert "private-auth-value" not in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [422, 500])
async def test_only_matching_definitive_api_status_resolves_effect(setup, status):
    import json

    ctrl, api, authority, payload = setup
    original = api.create

    def reject(body):
        if body["kind"] == "DataVolume":
            error = ApiException(status=status)
            error.body = json.dumps(
                {
                    "apiVersion": "v1",
                    "kind": "Status",
                    "status": "Failure",
                    "code": 422,
                    "reason": "Invalid",
                }
            )
            raise error
        return original(body)

    api.create = reject
    await ctrl._do_create_serialized(payload)
    assert authority.row["effects"][-1]["state"] == (
        "rejected" if status == 422 else "issued"
    )
    assert authority.surrenders == []


@pytest.mark.asyncio
async def test_protocol_specific_endpoint_cannot_fall_back_to_legacy(setup):
    import json
    from shared.vm_lifecycle_auth import sign_payload, verify_payload, AUTH_FIELD

    ctrl, api, authority, payload = setup
    ctrl._verify_lifecycle_request = AsyncMock(return_value=True)
    missing = {k: v for k, v in payload.items() if k != "creation_retry"}
    request = sign_payload(
        missing, direction="request", operation="creation_retry_create", secret=SECRET
    )
    response = await ctrl.http_creation_retry(
        SimpleNamespace(json=AsyncMock(return_value=request))
    )
    assert response.status == 400
    assert api.writes == []
    ctrl._verify_lifecycle_request.assert_awaited_once_with(
        request, "creation_retry_create", mutating=True
    )
    assert verify_payload(
        json.loads(response.text),
        direction="response",
        operation="creation_retry_create",
        secret=SECRET,
        expected_correlation_id=request[AUTH_FIELD]["request_id"],
    )


@pytest.mark.asyncio
async def test_busy_protocol_endpoint_signs_pending_after_owner_check(
    setup, monkeypatch
):
    import json
    from shared.vm_lifecycle_auth import sign_payload, verify_payload, AUTH_FIELD

    ctrl, api, authority, payload = setup
    monkeypatch.setattr(settings, "CREATION_LOCK_WAIT_SECONDS", 0.01)
    ctrl._verify_lifecycle_request = AsyncMock(return_value=True)
    signed = sign_payload(
        payload, direction="request", operation="creation_retry_create", secret=SECRET
    )
    lock = ctrl._lifecycle_lock_for(payload["job_id"])
    await lock.acquire()
    try:
        response = await asyncio.wait_for(
            ctrl.http_creation_retry(
                SimpleNamespace(json=AsyncMock(return_value=signed))
            ),
            timeout=1,
        )
    finally:
        lock.release()
    assert response.status == 200
    body = json.loads(response.text)
    assert verify_payload(
        body,
        direction="response",
        operation="creation_retry_create",
        secret=SECRET,
        expected_correlation_id=signed[AUTH_FIELD]["request_id"],
    )
    assert body["status"] == "creation_pending"
    assert body["reason"] == "creation_observation_pending"
    ctrl._verify_lifecycle_request.assert_awaited_once_with(
        signed, "creation_retry_create", mutating=True
    )
    assert api.writes == []
    assert authority.row["effects"] == []


@pytest.mark.asyncio
async def test_old_controller_route_table_returns_404_without_legacy_create(setup):
    from aiohttp import web
    from aiohttp.test_utils import TestClient, TestServer
    from shared.vm_lifecycle_auth import sign_payload

    ctrl, api, authority, payload = setup
    legacy = AsyncMock(
        side_effect=AssertionError("protocol must not invoke legacy create")
    )
    app = web.Application()
    app.router.add_post("/vms", legacy)
    async with TestClient(TestServer(app)) as client:
        response = await client.post(
            "/vm-creation/create",
            json=sign_payload(
                payload,
                direction="request",
                operation="creation_retry_create",
                secret=SECRET,
            ),
        )
        assert response.status == 404
    legacy.assert_not_awaited()
    assert api.writes == []


@pytest.mark.asyncio
async def test_unsealed_creation_carrier_does_not_break_other_cleanup_inventory(setup):
    from shared.vm_creation_issuance import CREATION_INTENT_ANNOTATION

    ctrl, api, authority, payload = setup
    ctrl.coordination_api.list_namespaced_lease = lambda **kw: {
        "items": [
            {
                "metadata": {
                    "labels": {"srw.io/vm-workspace-cleanup-carrier": "true"},
                    "annotations": {CREATION_INTENT_ANNOTATION: "{}"},
                }
            }
        ]
    }
    # An unsealed publication is never source evidence or actuation authority;
    # its database reservation still excludes conflicting owner/PVC cleanup.
    assert await ctrl._list_workspace_cleanup_carriers() == ()
    assert api.writes == []


def foreign_vm(payload):
    return {
        "apiVersion": "kubevirt.io/v1",
        "kind": "VirtualMachine",
        "metadata": {
            "name": "agent-vm-" + payload["job_id"],
            "namespace": settings.VM_NAMESPACE,
            "uid": str(uuid4()),
            "labels": {
                "srw.io/owner-kind": "job",
                "srw.io/owner-id": payload["job_id"],
            },
            "annotations": {"srw.io/provision-generation": str(uuid4())},
        },
        "spec": {
            "template": {
                "spec": {
                    "volumes": [
                        {
                            "name": "rootdisk",
                            "dataVolume": {
                                "name": "agent-vm-" + payload["job_id"] + "-rootdisk"
                            },
                        },
                        {
                            "name": "cloud-init",
                            "cloudInitNoCloud": {
                                "secretRef": {
                                    "name": "agent-vm-"
                                    + payload["job_id"]
                                    + "-cloudinit"
                                }
                            },
                        },
                    ]
                }
            }
        },
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("same_generation", [False, True])
async def test_unproven_existing_vm_receives_no_new_dependencies(
    setup, same_generation
):
    ctrl, api, authority, payload = setup
    vm = foreign_vm(payload)
    if same_generation:
        vm["metadata"]["annotations"]["srw.io/provision-generation"] = payload[
            "provision_generation"
        ]
    api.objects["VirtualMachine", vm["metadata"]["name"]] = vm
    result = await ctrl._do_create_serialized(payload)
    assert result["status"] == "creation_attention"
    assert api.writes == []
    assert authority.row["effects"] == []


@pytest.mark.asyncio
async def test_a_creation_waits_while_the_old_vm_of_its_name_shuts_down(setup):
    """The name is free when the guest is down. That is a wait, not something
    for a person to look at, and nothing is made before it."""
    ctrl, api, authority, payload = setup
    vm = foreign_vm(payload)
    vm["metadata"]["deletionTimestamp"] = "2026-12-24T00:00:00Z"
    name = vm["metadata"]["name"]
    api.objects["VirtualMachine", name] = vm

    result = await ctrl._do_create_serialized(payload)

    assert (result["status"], result["reason"]) == ("creation_pending", "capacity_wait")
    assert result["waits_for_vm"] == name
    assert api.writes == [] and authority.row["effects"] == []

    del api.objects["VirtualMachine", name]
    result = await poll_until_terminal(ctrl._do_create_serialized, payload)
    assert result["status"] == "created"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "stage,forbidden",
    [("rootdisk", "DataVolume"), ("cloud_init", "Secret"), ("vm", "VirtualMachine")],
)
async def test_unexpected_vm_after_grant_prevents_fresh_effect(setup, stage, forbidden):
    ctrl, api, authority, payload = setup
    original = authority.call

    async def appear_after_grant(path, body, *, operation):
        result = await original(path, body, operation=operation)
        if (
            path.endswith("begin-effect")
            and verify_creation_carrier(body["carrier"], secret=SECRET)["effect_kind"]
            == stage
        ):
            vm = foreign_vm(payload)
            api.objects["VirtualMachine", vm["metadata"]["name"]] = vm
        return result

    ctrl._workspace_cleanup_authority_request = appear_after_grant
    result = await poll_until_terminal(ctrl._do_create_serialized, payload)
    assert result["status"] == "creation_attention"
    assert forbidden not in api.writes
    assert authority.row["effects"][-1]["state"] == "rejected"
    assert authority.row["effects"][-1]["evidence"] == {
        "outcome": "not_attempted",
        "reason": "creation_existing_vm_unproven",
    }
    issued_nonce = authority.row["effects"][-1]["carrier_intent"]["effect_nonce"]
    writes = list(api.writes)
    del api.objects["VirtualMachine", "agent-vm-" + payload["job_id"]]
    replay = await ctrl._do_create_serialized(payload)
    assert replay["status"] == "creation_attention"
    assert api.writes == writes
    assert (
        authority.row["effects"][-1]["carrier_intent"]["effect_nonce"] == issued_nonce
    )
