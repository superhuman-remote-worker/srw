import asyncio
from copy import deepcopy
import json
import threading
from types import SimpleNamespace
from uuid import uuid4

import pytest

from vm_controller import resource_inventory
from vm_controller.resource_inventory import ResourceInventoryCollector
from tests.test_vm_resource_placement import node
from tests.test_infrastructure_metering_pod_normalization import _pod


def page(items, *, rv="10", continuation=""):
    return {
        "metadata": {"resourceVersion": rv, "continue": continuation},
        "items": items,
    }


def fixture(*, max_items=100, max_bytes=100000):
    pages = {
        kind: [page([])]
        for kind in (
            "nodes",
            "pods",
            "vms",
            "vmis",
            "pvcs",
            "pvs",
            "storage_classes",
            "dvs",
        )
    }
    pages["nodes"] = [page([node()])]
    pages["pods"] = [page([_pod()])]
    calls = []

    def listing(kind):
        def get(**kwargs):
            calls.append((kind, kwargs))
            sequence = pages[kind]
            value = sequence.pop(0) if len(sequence) > 1 else sequence[0]
            if isinstance(value, Exception):
                raise value
            return deepcopy(value)

        return get

    collector = ResourceInventoryCollector(
        core=SimpleNamespace(
            list_node=listing("nodes"),
            list_pod_for_all_namespaces=listing("pods"),
            list_namespaced_persistent_volume_claim=listing("pvcs"),
            list_persistent_volume=listing("pvs"),
        ),
        custom=SimpleNamespace(
            list_namespaced_custom_object=lambda **kw: listing(
                {
                    "virtualmachines": "vms",
                    "virtualmachineinstances": "vmis",
                    "datavolumes": "dvs",
                }[kw["plural"]]
            )(**kw)
        ),
        storage=SimpleNamespace(list_storage_class=listing("storage_classes")),
        namespace="workers",
        cluster_id="test-cluster",
        controller_id=str(uuid4()),
        policy_digest="sha256:" + "a" * 64,
        label_keys=("kubernetes.io/hostname", "zone", "generation"),
        max_items=max_items,
        max_bytes=max_bytes,
        request_timeout_seconds=1,
        collection_timeout_seconds=10,
    )
    return collector, pages, calls


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "stage", ("_document", "normalize_inventory", "canonical_snapshot")
)
async def test_cpu_conversion_keeps_controller_event_loop_responsive(
    monkeypatch,
    stage,
):
    collector, _, _ = fixture()
    loop = asyncio.get_running_loop()
    loop_progress = threading.Event()
    original = getattr(resource_inventory, stage)

    def guarded(*args, **kwargs):
        if stage == "canonical_snapshot" and not args[0]["complete"]:
            return original(*args, **kwargs)
        loop.call_soon_threadsafe(loop_progress.set)
        if not loop_progress.wait(timeout=2):
            raise RuntimeError("controller event loop blocked during conversion")
        return original(*args, **kwargs)

    monkeypatch.setattr(resource_inventory, stage, guarded)
    snapshot = await collector.collect(1)

    assert loop_progress.is_set()
    assert snapshot["complete"] is True


@pytest.mark.asyncio
@pytest.mark.parametrize("stage", ("_document", "normalize_inventory"))
async def test_cancellation_drains_cpu_conversion_worker(monkeypatch, stage):
    collector, _, _ = fixture()
    entered, release, exited = (threading.Event(), threading.Event(), threading.Event())
    original = getattr(resource_inventory, stage)

    def blocked(*args, **kwargs):
        entered.set()
        try:
            if not release.wait(timeout=2):
                raise RuntimeError("conversion worker was not released")
            return original(*args, **kwargs)
        finally:
            exited.set()

    monkeypatch.setattr(resource_inventory, stage, blocked)
    task = asyncio.create_task(collector.collect(1))
    try:
        assert await asyncio.to_thread(entered.wait, 2)
        task.cancel()
        await asyncio.sleep(0)
        assert not task.done()
    finally:
        release.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert exited.is_set()


@pytest.mark.asyncio
@pytest.mark.parametrize("stage", ("_document", "normalize_inventory"))
@pytest.mark.parametrize("worker_fails", (False, True))
async def test_repeated_cancellation_drains_conversion_worker(
    monkeypatch,
    stage,
    worker_fails,
):
    collector, _, _ = fixture()
    entered, release, exited = (threading.Event(), threading.Event(), threading.Event())
    original = getattr(resource_inventory, stage)

    def blocked(*args, **kwargs):
        entered.set()
        try:
            if not release.wait(timeout=2):
                raise RuntimeError("conversion worker was not released")
            if worker_fails:
                raise RuntimeError("private worker error")
            return original(*args, **kwargs)
        finally:
            exited.set()

    monkeypatch.setattr(resource_inventory, stage, blocked)
    task = asyncio.create_task(collector.collect(1))
    loop = asyncio.get_running_loop()
    try:
        assert await asyncio.to_thread(entered.wait, 2)
        task.cancel()
        # The worker has already entered. This callback is queued after the
        # cancelled collector wakes, so the first drain await has begun.
        drain_started = asyncio.Event()
        loop.call_soon(drain_started.set)
        await drain_started.wait()
        assert not task.done()

        task.cancel()
        second_cancel_delivered = asyncio.Event()
        loop.call_soon(second_cancel_delivered.set)
        await second_cancel_delivered.wait()
        assert not task.done()
    finally:
        release.set()
        assert await asyncio.to_thread(exited.wait, 2)
    with pytest.raises(asyncio.CancelledError):
        await task


@pytest.mark.asyncio
async def test_collects_complete_scope_without_serializing_private_fields():
    collector, pages, calls = fixture()
    raw = pages["pods"][0]["items"][0]
    raw["metadata"]["annotations"] = {"private": "DO_NOT_EMIT"}
    raw["spec"]["containers"][0].update(
        image="DO_NOT_EMIT", env=[{"name": "SECRET", "value": "DO_NOT_EMIT"}]
    )
    raw["status"]["message"] = "DO_NOT_EMIT"
    pages["nodes"][0]["items"][0]["metadata"]["labels"]["private-label"] = "DO_NOT_EMIT"
    result = await collector.collect(1)
    assert result["complete"] is True
    assert result["pods"][0]["requests"] == {
        "cpu_millicores": 100,
        "memory_bytes": 1024**3,
        "kvm_devices": 0,
    }
    assert "DO_NOT_EMIT" not in json.dumps(result)
    assert {kind for kind, _ in calls} == set(result["resource_versions"])
    assert all("namespace" not in kwargs for kind, kwargs in calls if kind == "pods")
    assert all(kwargs["_request_timeout"] <= 1 for _, kwargs in calls)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "volume", ["gone", "with_its_class", "another_claims", "elsewhere", "not_named"]
)
@pytest.mark.parametrize("phase", ["Lost", "Bound"])
async def test_a_lost_volume_does_not_hide_the_rest_of_the_cluster(volume, phase):
    """These are the cases in which Kubernetes calls a claim ``Lost``.

    While a claim reads ``Bound``, the same is a contradiction as before."""
    collector, pages, _ = fixture()
    claim = str(uuid4())
    spec = {} if volume == "not_named" else {"volumeName": "pv-1"}
    if volume == "with_its_class":
        # Somebody has removed the storage system.
        spec["storageClassName"] = "removed"
    pages["pvcs"] = [
        page(
            [
                {
                    "metadata": {"uid": claim, "name": "root", "namespace": "workers"},
                    "spec": spec,
                    "status": {"phase": phase},
                }
            ]
        )
    ]
    if volume in ("another_claims", "elsewhere"):
        namespace = "workers" if volume == "another_claims" else "other"
        pages["pvs"] = [
            page(
                [
                    {
                        "metadata": {"uid": str(uuid4()), "name": "pv-1"},
                        "spec": {
                            "claimRef": {"uid": str(uuid4()), "namespace": namespace}
                        },
                    }
                ]
            )
        ]

    snapshot = await collector.collect(1)

    if phase == "Bound":
        assert (snapshot["complete"], snapshot["reason"]) == (
            False,
            "identity_unproven",
        )
        return
    assert snapshot["complete"] is True, snapshot["reason"]
    assert len(snapshot["nodes"]) == 1
    assert snapshot["pvcs"] == [
        {
            "uid": claim,
            "name": "root",
            "pv_uid": None,
            "pv_name": None,
            "storage_class_uid": None,
            "phase": "Lost",
        }
    ]


@pytest.mark.asyncio
async def test_mixed_cluster_keeps_non_vm_node_and_its_external_demand():
    from shared.vm_resource_accounting import account_inventory
    from shared.vm_resource_admission import ResourceVector
    from shared.vm_resource_placement import node_exclusion
    from tests.test_vm_launcher_profile import installed_cr

    collector, pages, _ = fixture()
    worker = pages["nodes"][0]["items"][0]
    worker["metadata"]["labels"]["kubernetes.io/arch"] = "amd64"
    worker["status"]["allocatable"].update(
        {
            "ephemeral-storage": "100G",
            "devices.kubevirt.io/tun": "8",
            "devices.kubevirt.io/vhost-net": "8",
        }
    )
    control = deepcopy(worker)
    control["metadata"].update(name="control", uid=str(uuid4()))
    control["metadata"]["labels"]["kubernetes.io/hostname"] = "control"
    for device in ["kvm", "tun", "vhost-net"]:
        del control["status"]["allocatable"]["devices.kubevirt.io/" + device]
    pages["nodes"][0]["items"].append(control)
    pages["pods"][0]["items"][0]["spec"]["nodeName"] = "control"
    collector.protocol = 2
    collector.kubevirt_namespace = collector.kubevirt_name = "kubevirt"
    collector.label_keys.append("kubernetes.io/arch")
    raw_cr = installed_cr()
    raw_cr["metadata"]["resourceVersion"] = "11"
    collector.custom.get_namespaced_custom_object = lambda **kwargs: deepcopy(raw_cr)
    collector.core.list_namespaced_limit_range = lambda **kwargs: page([])

    result = await collector.collect(1)
    assert result["complete"] is True
    assert {n["name"] for n in result["nodes"]} == {"node-a", "control"}
    accounted = account_inventory(result, [], headroom=ResourceVector(0, 0, 0))
    control_cost = accounted.nodes[control["metadata"]["uid"]]
    assert control_cost.external.cpu_millicores == 100
    assert control_cost.external.memory_bytes == 1024**3
    assert control_cost.available.cpu_millicores == 7900
    assert control_cost.available.kvm_devices == 0
    assert control_cost.available.tun_devices == 0
    assert control_cost.available.vhost_net_devices == 0
    assert node_exclusion(control) == "kvm_unavailable"
    assert node_exclusion(worker) is None


@pytest.mark.asyncio
@pytest.mark.parametrize("kubevirt_version", ["v1.6.6", "v1.8.4"])
async def test_protocol_two_gets_exact_installed_cr_and_limitranges_without_raw_dump(
    kubevirt_version,
):
    from tests.test_vm_launcher_profile import installed_cr

    collector, pages, calls = fixture()
    node = pages["nodes"][0]["items"][0]
    node["metadata"]["labels"]["kubernetes.io/arch"] = "amd64"
    node["status"]["allocatable"].update(
        {
            "ephemeral-storage": "100G",
            "devices.kubevirt.io/tun": "8",
            "devices.kubevirt.io/vhost-net": "8",
        }
    )
    collector.protocol = 2
    collector.kubevirt_namespace = "kubevirt"
    collector.kubevirt_name = "kubevirt"
    collector.label_keys.append("kubernetes.io/arch")
    raw_cr = installed_cr()
    raw_cr["status"].update(
        targetKubeVirtVersion=kubevirt_version, observedKubeVirtVersion=kubevirt_version
    )
    raw_cr["metadata"]["resourceVersion"] = "11"
    raw_cr["spec"]["private"] = "DO_NOT_EMIT"
    observed = []

    def get_cr(**kwargs):
        observed.append(kwargs)
        return deepcopy(raw_cr)

    collector.custom.get_namespaced_custom_object = get_cr
    collector.core.list_namespaced_limit_range = lambda **kwargs: page([])
    result = await collector.collect(1)
    assert result["complete"] is True
    assert result["protocol"] == 2
    assert result["installed_profile"]["profile"]["kubevirtVersion"] == kubevirt_version
    assert result["nodes"][0]["allocatable"]["ephemeral_storage_bytes"] == 100000000000
    assert result["resource_versions"]["kubevirt"] == "11"
    assert observed[0]["namespace"] == "kubevirt" and observed[0]["name"] == "kubevirt"
    assert "DO_NOT_EMIT" not in json.dumps(result)
    raw_cr["status"]["observedGeneration"] = 2
    refused = await collector.collect(2)
    assert refused["complete"] is False
    assert refused["installed_profile"] is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "fault,reason",
    [
        ("repeat", "collection_incomplete"),
        ("rv", "collection_incomplete"),
        ("api", "collection_failed"),
        ("duplicate", "identity_unproven"),
        ("missing-node", "identity_unproven"),
    ],
)
async def test_pagination_or_identity_failure_invalidates_whole_snapshot(fault, reason):
    collector, pages, _ = fixture()
    if fault in {"repeat", "rv"}:
        pages["nodes"][0]["metadata"]["continue"] = "next"
        pages["nodes"].append(
            page([], rv="11" if fault == "rv" else "10", continuation="next")
        )
    elif fault == "api":
        pages["pods"] = [RuntimeError("DO_NOT_EMIT")]
    elif fault == "duplicate":
        pages["nodes"][0]["items"].append(deepcopy(pages["nodes"][0]["items"][0]))
    else:
        pages["nodes"][0]["items"] = []
    result = await collector.collect(1)
    assert result["complete"] is False and result["reason"] == reason
    assert all(result[kind] == [] for kind in result["resource_versions"])
    assert result["nodes"] == result["pods"] == []
    assert "DO_NOT_EMIT" not in json.dumps(result)


@pytest.mark.asyncio
async def test_item_limit_counts_all_pages_before_sanitization():
    collector, _, _ = fixture(max_items=1)
    result = await collector.collect(1)
    assert result["reason"] == "item_limit" and not result["complete"]


@pytest.mark.asyncio
async def test_valid_pagination_preserves_one_kind_resource_version():
    collector, pages, calls = fixture()
    pages["nodes"][0]["metadata"]["continue"] = "next"
    pages["nodes"].append(page([]))
    result = await collector.collect(1)
    assert result["complete"] is True
    assert [kwargs.get("_continue") for kind, kwargs in calls if kind == "nodes"] == [
        None,
        "next",
    ]


@pytest.mark.asyncio
async def test_cancellation_waits_for_bounded_synchronous_collection_call():
    import threading

    collector, _, _ = fixture()
    entered, released, finished = (
        threading.Event(),
        threading.Event(),
        threading.Event(),
    )

    def blocked(**kwargs):
        entered.set()
        released.wait(timeout=0.5)
        finished.set()
        return page([])

    collector.core.list_node = blocked
    task = asyncio.create_task(collector.collect(1))
    await asyncio.to_thread(entered.wait, 1)
    task.cancel()
    await asyncio.sleep(0)
    assert not task.done()
    released.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert finished.is_set()


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["vms", "vmis", "pvcs", "dvs"])
async def test_namespaced_list_never_relabels_foreign_objects(kind):
    collector, pages, _ = fixture()
    pages[kind] = [
        page(
            [
                {
                    "metadata": {
                        "uid": str(uuid4()),
                        "name": "foreign",
                        "namespace": "other",
                    }
                }
            ]
        )
    ]
    result = await collector.collect(1)
    assert not result["complete"] and result["reason"] == "identity_unproven"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "mutation", ["foreign_group", "wrong_name", "wrong_uid", "exact"]
)
async def test_managed_pod_association_requires_exact_kubevirt_reference(mutation):
    collector, pages, _ = fixture()
    vmi = {
        "apiVersion": "kubevirt.io/v1",
        "kind": "VirtualMachineInstance",
        "metadata": {"uid": str(uuid4()), "name": "vmi-a", "namespace": "workers"},
        "status": {"phase": "Running", "nodeName": "node-a"},
    }
    pages["vmis"] = [page([vmi])]
    ref = {
        "apiVersion": "kubevirt.io/v1",
        "kind": "VirtualMachineInstance",
        "uid": vmi["metadata"]["uid"],
        "name": "vmi-a",
        "controller": True,
    }
    if mutation == "foreign_group":
        ref["apiVersion"] = "foreign.example/v1"
    elif mutation == "wrong_name":
        ref["name"] = "different"
    elif mutation == "wrong_uid":
        ref["uid"] = str(uuid4())
    pages["pods"][0]["items"][0]["metadata"]["ownerReferences"] = [ref]
    result = await collector.collect(1)
    if mutation == "exact":
        assert result["complete"] and result["pods"][0]["vmi_uid"] == ref["uid"]
    elif mutation == "foreign_group":
        assert result["complete"] and result["pods"][0]["vmi_uid"] is None
    else:
        assert not result["complete"]
