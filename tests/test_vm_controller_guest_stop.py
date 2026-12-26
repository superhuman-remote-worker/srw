"""How the guest of a deleted VM ended, as the controller saw it."""

import asyncio

import pytest

from vm_controller.guest_stop import GuestStopObserver

VM = {"name": "agent-vm-owner-1", "generation": "generation-1"}
MACHINE = {**VM, "vmi_uid": "vmi-1", "grace_s": 180}


class Cluster:
    """The machine as Kubernetes shows it, and a clock that only sleep moves."""

    def __init__(self, *phases):
        # One entry for each read, the last one for all that follow. None: gone.
        self.phases = list(phases)
        self.uid = "vmi-1"
        self.now = 1000.0
        self.reads: list[float] = []
        self.observer = GuestStopObserver(
            self.read, clock=lambda: self.now, sleep=self.sleep
        )

    async def read(self, name):
        assert name == VM["name"]
        self.reads.append(self.now)
        phase = self.phases.pop(0) if len(self.phases) > 1 else self.phases[0]
        if isinstance(phase, Exception):
            raise phase
        if phase is None:
            return None
        return {"metadata": {"uid": self.uid}, "status": {"phase": phase}}

    async def sleep(self, seconds):
        self.now += seconds
        await asyncio.sleep(0)

    async def settled(self):
        # The observer's own tasks: nothing here may take real time.
        others = asyncio.all_tasks() - {asyncio.current_task()}
        await asyncio.wait_for(asyncio.gather(*others), timeout=5)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("phases", "outcome"),
    [
        (("Running", "Running", "Succeeded", None), "clean"),
        (("Running", "Failed", None), "killed"),
        # Gone between two reads. Nobody saw how.
        (("Running", None), "unknown"),
        ((None,), "unknown"),
        # One read that fails says nothing about the machine.
        (("Running", RuntimeError("503"), "Succeeded", None), "clean"),
        (None, "unknown"),
    ],
    ids=["clean", "killed", "gone_while_running", "gone", "one_bad_read", "unwatched"],
)
async def test_outcome(phases, outcome, caplog):
    cluster = Cluster(*(phases or (None,)))
    if phases is not None:
        cluster.observer.watch(**MACHINE)
        await cluster.settled()

    assert cluster.observer.outcome(**VM) == outcome
    warnings = [r.getMessage() for r in caplog.records if r.levelname == "WARNING"]
    assert len(warnings) == (outcome == "killed")
    if warnings:
        assert "owner-1" in warnings[0] and "may be missing" in warnings[0]
        # KubeVirt has one phase for a guest that was killed and one that crashed.
        assert "crashed" in warnings[0] and "killed" not in warnings[0]


@pytest.mark.asyncio
async def test_watch_ends_after_grace_and_60_seconds():
    cluster = Cluster("Running")
    cluster.observer.watch(**MACHINE)
    await cluster.settled()

    assert cluster.reads[0] == 1000 and cluster.reads[-1] == 1000 + 180 + 60 - 1
    assert len(cluster.reads) == 180 + 60
    assert cluster.observer.outcome(**VM) == "unknown"


@pytest.mark.asyncio
async def test_a_repeated_delete_keeps_what_is_known():
    """The orchestrator asks again when an answer was lost."""
    cluster = Cluster("Running", "Failed", None)
    cluster.observer.watch(**MACHINE)
    cluster.observer.watch(**MACHINE)
    await cluster.settled()
    assert len(cluster.reads) == 2

    cluster.observer.watch(**MACHINE)
    await cluster.settled()
    assert cluster.observer.outcome(**VM) == "killed"
    assert len(cluster.reads) == 2


@pytest.mark.asyncio
async def test_another_machine_of_the_same_vm_starts_anew():
    cluster = Cluster("Succeeded")
    cluster.observer.watch(**MACHINE)
    await cluster.settled()
    assert cluster.observer.outcome(**VM) == "clean"

    # The name now belongs to a machine that nobody watches.
    cluster.uid = "vmi-2"
    cluster.observer.watch(**{**MACHINE, "vmi_uid": "vmi-3"})
    await cluster.settled()
    assert cluster.observer.outcome(**VM) == "unknown"


@pytest.mark.asyncio
async def test_memory_is_bounded():
    cluster = Cluster("Succeeded")
    for number in range(300):
        cluster.observer.watch(**{**MACHINE, "generation": f"generation-{number}"})
    # What was dropped is not followed any more either.
    followed = asyncio.all_tasks() - {asyncio.current_task()}
    assert sum(not task.cancelling() for task in followed) == 256
    await asyncio.sleep(0)
    await asyncio.sleep(0)

    known = [
        number
        for number in range(300)
        if cluster.observer.outcome(name=VM["name"], generation=f"generation-{number}")
        == "clean"
    ]
    assert known == list(range(300 - 256, 300))
    assert len(cluster.reads) == 256


@pytest.mark.asyncio
async def test_another_generation_is_unknown():
    cluster = Cluster("Succeeded")
    cluster.observer.watch(**MACHINE)
    await cluster.settled()

    assert cluster.observer.outcome(**VM) == "clean"
    assert (
        cluster.observer.outcome(name=VM["name"], generation="generation-2")
        == "unknown"
    )
