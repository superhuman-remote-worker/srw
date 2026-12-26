"""How the guest of a deleted VM ended. A record, never a proof.

KubeVirt deletes the machine (the VMI) soon after its guest ended, and the
controller has no right to watch it. So it reads the machine once a second from
the delete on, and keeps what it saw last. It keeps that in memory only: after a
restart of the controller the answer is ``unknown``, and so it is when the
machine went between two reads. Nothing may depend on the answer.
"""

import asyncio
import logging
import time
from collections import OrderedDict
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from typing import Literal

log = logging.getLogger("vm_controller.guest_stop")

GuestStop = Literal["clean", "killed", "unknown"]

# The phase of a machine that ended. ``Failed``: the guest did not shut down in
# its time, or crashed.
_ENDED: dict[object, GuestStop] = {"Succeeded": "clean", "Failed": "killed"}
READ_EVERY_S = 1
# KubeVirt gives the launcher 30 s more than the guest.
AFTER_GRACE_S = 60
MAX_REMEMBERED = 256


@dataclass(slots=True)
class _Watch:
    vmi_uid: str
    until: float
    outcome: GuestStop = "unknown"
    # Also the reference that keeps the task alive.
    task: asyncio.Task | None = field(default=None, repr=False)


class GuestStopObserver:
    """``read`` gives the machine of a VM by the VM's name, None when it is gone."""

    def __init__(
        self,
        read: Callable[[str], Awaitable[Mapping | None]],
        *,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ):
        self._read = read
        self._clock = clock
        self._sleep = sleep
        self._watches: OrderedDict[tuple[str, str], _Watch] = OrderedDict()

    def watch(self, *, name: str, generation: str, vmi_uid: str, grace_s: int) -> None:
        """Follow this machine until it is gone, at most its grace and 60 s."""
        until = self._clock() + grace_s + AFTER_GRACE_S
        known = self._watches.pop((name, generation), None)
        if known is not None and known.vmi_uid == vmi_uid:
            # A repeated delete. What was seen stays.
            self._watches[name, generation] = known
            known.until = until
            if known.outcome != "unknown" or not known.task.done():
                return
        elif known is not None:
            known.task.cancel()
        watch = _Watch(vmi_uid, until)
        watch.task = asyncio.create_task(self._follow(name, watch))
        self._watches[name, generation] = watch
        while len(self._watches) > MAX_REMEMBERED:
            _, oldest = self._watches.popitem(last=False)
            oldest.task.cancel()

    def outcome(self, *, name: str, generation: str) -> GuestStop:
        watch = self._watches.get((name, generation))
        return "unknown" if watch is None else watch.outcome

    async def _follow(self, name: str, watch: _Watch) -> None:
        while self._clock() < watch.until:
            try:
                machine = await self._read(name)
            except Exception as exc:
                log.debug("The machine of %s could not be read: %s", name, exc)
            else:
                if (
                    machine is None
                    or machine.get("metadata", {}).get("uid") != watch.vmi_uid
                ):
                    return
                watch.outcome = _ENDED.get(
                    machine.get("status", {}).get("phase"), "unknown"
                )
                if watch.outcome == "killed":
                    log.warning(
                        "The guest of %s (Job or Session %s) did not shut down "
                        "normally: it was stopped after its time, or it crashed. "
                        "Files written shortly before may be missing.",
                        name,
                        name.removeprefix("agent-vm-"),
                    )
                if watch.outcome != "unknown":
                    return
            await self._sleep(READ_EVERY_S)
