"""One contract for sleep and wake, for every kind of workspace.

A workspace that waits for a person falls asleep: its compute (a Pod or a VM)
goes, its files stay. The person's next instruction, or opening it, wakes it
with those files. :class:`SleepContract` holds one test per rule. No rule
knows a kind: each drives a :class:`SleepKind`, an adapter over the product's
own functions with a fake cluster and a fake snapshot store.

A kind's own test file defines the adapter, the fixture ``kind`` and one class
per kind::

    class TestSessionOnAVolume(SleepContract):
        gaps = {"files_survive": "Slice 2, task 4: volumes are excluded"}

        @pytest_asyncio.fixture
        async def kind(self, database, actor, monkeypatch): ...

``gaps`` names the rules the kind does not follow yet, with the work that
closes each. Such a rule is expected to fail; when it starts to pass, the run
is red until its line is removed.

This module has no tests of its own and is not edited for a kind.
"""

import asyncio
import logging
from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import ClassVar, Literal

import pytest

State = Literal["awake", "going_to_sleep", "asleep", "waking", "needs_attention"]
Cut = Literal["before_stop", "after_stop", "after_delete", "during_wake"]

#: A file in the workspace, its text in an archive from long ago, and a wait
#: well past the wait setting (15 minutes).
FILE = "notes.txt"
OLDER = "an older text"
LONG = 60


@dataclass
class Storage:
    """Where files are. The fakes of a kind copy between these; the suite only
    reads."""

    #: Claim or root disk UID -> {name: text}.
    volumes: dict[str, dict[str, str]] = field(default_factory=dict)
    #: Pod or VM UID -> {name: text}; dies with it.
    computes: dict[str, dict[str, str]] = field(default_factory=dict)
    #: The owner's object in the snapshot store.
    archive: dict[str, str] | None = None


class SleepKind(ABC):
    """One owner of one kind, driven through the product's own functions."""

    #: For people, as in "Session on a volume".
    label: str
    #: The owner's id, as the product's log lines name it.
    owner_id: str
    keeps_volume: bool
    storage: Storage
    #: Names of unfinished work this kind can have.
    holds: tuple[str, ...]
    #: Passes that may fail before it says so.
    failures_before_attention: int

    @abstractmethod
    async def start_waiting(self, *, minutes: int) -> None:
        """Its work is done and it waits for a person, since ``minutes`` ago.
        Whatever happened to it before (a failed try) is at least that old."""

    @abstractmethod
    async def hold(self, name: str) -> None:
        """Add one of ``holds``."""

    @abstractmethod
    async def finish(self, name: str) -> None:
        """End what :meth:`hold` added. It has waited as long as before."""

    @abstractmethod
    async def write(self, name: str, text: str) -> None:
        """Write a file into the running workspace.

        A kind that keeps its volume has an older archive too, with the record
        the product reads for it: it holds the *first* text of each name. A
        wake that unpacks it over the volume loses every later text.
        """

    @abstractmethod
    async def read(self, name: str) -> str | None:
        """A file of the running workspace. None: not there, or nothing runs."""

    @abstractmethod
    async def connect(self) -> None:
        """A person opens it (SSH or IDE)."""

    @abstractmethod
    async def disconnect(self, *, minutes_ago: int) -> None:
        """That connection ended ``minutes_ago`` minutes ago. Called again, it
        moves that time."""

    @abstractmethod
    async def reply(self) -> None:
        """The person's next instruction."""

    @abstractmethod
    async def pass_(self) -> None:
        """One background pass: choose, then sleep."""

    @abstractmethod
    async def settle(self) -> None:
        """Background passes until nothing moves, the wake's included.

        It runs only what the product itself would run: a wake that nobody
        asked for, neither a person nor work that waits, does not start here.
        """

    @abstractmethod
    async def state(self) -> State:
        """From what the API shows, not from the row."""

    @abstractmethod
    async def reason(self) -> str | None:
        """The reason the API shows beside the state."""

    @abstractmethod
    async def work_starts(self) -> int:
        """How often work began since :meth:`start_waiting`."""

    @abstractmethod
    async def computes_created(self) -> int:
        """How many Pods or VMs were created for it, ever."""

    @abstractmethod
    def cut(self, at: Cut, then: Callable[[], Awaitable[None]] | None = None) -> None:
        """Interrupt the next sleep or wake at ``at``, once.

        Without ``then`` it stops there for good, as when the orchestrator is
        killed; :meth:`pass_` and :meth:`settle` return. With ``then``, that
        runs there (a person acts in the middle) and the sleep or wake then
        goes on with what it knew.

        ``before_stop``: last moment at which a person still wins;
        ``after_stop``: the work inside is stopped, the compute is there;
        ``after_delete``: the compute is gone, the sleep not yet finished;
        ``during_wake``: the new compute is created and not ready.
        """

    @abstractmethod
    def cut_reached(self) -> bool:
        """Whether the last :meth:`cut` interrupted something. The adapter
        notes it where it interrupts; it does not conclude it from a state."""

    @abstractmethod
    async def restart(self) -> None:
        """New service objects, same database and cluster. What the dead
        orchestrator held has run out: its leases, claims and retry pauses.
        A wake it had only scheduled is gone with it."""

    @abstractmethod
    def switch(self, on: bool) -> None:
        """Switch the sleep on or off for the installation."""

    @abstractmethod
    def break_sleep(self) -> None:
        """The step before the settle fails until :meth:`mend`."""

    @abstractmethod
    def break_wake(self) -> None:
        """The new compute never starts until :meth:`mend`."""

    @abstractmethod
    def lose_volume(self) -> None:
        """The volume is deleted behind the product's back."""

    @abstractmethod
    def mend(self) -> None:
        """What was broken works again, and what the failed tries left behind
        has run out: their leases, claims and retry pauses."""

    @abstractmethod
    async def end(self) -> None:
        """End or Cancel; raises when the person is refused."""

    @abstractmethod
    async def delete(self) -> None:
        """Permanent Delete, after End or Cancel where the kind asks for it;
        raises when the person is refused."""

    @abstractmethod
    async def left_behind(self) -> set[str]:
        """What is still there of it: a subset of {"compute", "volume",
        "archive"}."""


async def _expect(kind: SleepKind, expected: State, when: str) -> None:
    found = await kind.state()
    assert found == expected, (
        f"{kind.label} is {found}, not {expected}, {when} "
        f"(reason: {await kind.reason()})"
    )


async def _expect_file(kind: SleepKind, text: str, when: str) -> None:
    found = await kind.read(FILE)
    assert found == text, (
        f"{kind.label}: the file reads {found!r}, not {text!r}, {when}"
    )


async def _expect_created(kind: SleepKind, expected: int, when: str) -> None:
    found = await kind.computes_created()
    assert found == expected, (
        f"{kind.label}: {found} computes were created, not {expected}, {when}"
    )


async def _expect_work_starts(kind: SleepKind, expected: int, when: str) -> None:
    found = await kind.work_starts()
    assert found == expected, (
        f"{kind.label}: work began {found} times, not {expected}, {when}"
    )


def _expect_the_cut(kind: SleepKind, where: str) -> None:
    assert kind.cut_reached(), f"{kind.label} was not interrupted {where}"


async def _write_over_an_older_one(kind: SleepKind, text: str) -> None:
    """Write the file twice. A kind that keeps its volume then has the older
    text in its archive, so that a rule sees which of the two it gets back."""
    await kind.write(FILE, OLDER)
    await kind.write(FILE, text)
    if kind.keeps_volume:
        assert (kind.storage.archive or {}).get(FILE) == OLDER, (
            f"{kind.label}: no older archive to tell the files apart"
        )


async def _fall_asleep(kind: SleepKind) -> None:
    await kind.start_waiting(minutes=LONG)
    await kind.pass_()
    await _expect(kind, "asleep", f"after a wait of {LONG} minutes and a pass")
    assert not kind.storage.computes, f"{kind.label} sleeps and its compute is there"


async def _wake_with(kind: SleepKind, text: str) -> None:
    await kind.reply()
    await kind.settle()
    await _expect(kind, "awake", "after a reply")
    await _expect_file(kind, text, "after the wake")


def _kept(kind: SleepKind) -> set[str]:
    """The texts of the file, wherever it still is."""
    storage = kind.storage
    places = [*storage.volumes.values(), *storage.computes.values()]
    if storage.archive is not None:
        places.append(storage.archive)
    return {place[FILE] for place in places if FILE in place}


def _snapshot(
    storage: Storage,
) -> tuple[dict[str, dict[str, str]], dict[str, str] | None]:
    """The volumes and the archive as they are now."""
    archive = None if storage.archive is None else dict(storage.archive)
    return {uid: dict(files) for uid, files in storage.volumes.items()}, archive


def _warnings(caplog: pytest.LogCaptureFixture, kind: SleepKind) -> list[str]:
    """The WARNING lines that name the owner."""
    return [
        record.getMessage()
        for record in caplog.records
        if record.levelno == logging.WARNING and kind.owner_id in record.getMessage()
    ]


@contextmanager
def _not_refused(kind: SleepKind, what: str):
    """A refusal breaks the rule, so it is a failed assertion like any other."""
    try:
        yield
    except AssertionError:
        raise
    except Exception as exc:
        raise AssertionError(f"{kind.label}: {what} was refused: {exc!r}") from exc


class SleepContract:
    """The rules, one ``test_<rule>`` each. The numbers are the rules of the
    plan "One idle sleep for all workspaces" (M4)."""

    #: Rule -> "Slice N, task M: why" for a rule the kind does not follow yet.
    gaps: ClassVar[dict[str, str]] = {}

    @staticmethod
    def rules() -> frozenset[str]:
        """The names of all rules."""
        return frozenset(
            name.removeprefix("test_")
            for name in vars(SleepContract)
            if name.startswith("test_") and name != "test_gaps_name_real_rules"
        )

    @pytest.fixture(autouse=True)
    def _expect_the_gaps_to_fail(self, request):
        rule = request.function.__name__.removeprefix("test_")
        if rule in self.gaps:
            request.applymarker(
                pytest.mark.xfail(
                    strict=True,
                    raises=(AssertionError, NotImplementedError),
                    reason=self.gaps[rule],
                )
            )

    def test_gaps_name_real_rules(self):
        unknown = sorted(set(self.gaps) - self.rules())
        assert not unknown, f"not a rule: {unknown}"
        unowned = sorted(
            rule for rule, why in self.gaps.items() if not why.startswith("Slice ")
        )
        assert not unowned, f"no slice closes: {unowned}"

    @pytest.mark.asyncio
    async def test_a_waiting_workspace_falls_asleep(self, kind):
        """Rules 1 and 3."""
        await _write_over_an_older_one(kind, "A")
        volumes = set(kind.storage.volumes)
        await kind.start_waiting(minutes=14)
        await kind.pass_()
        await _expect(kind, "awake", "after a wait of 14 minutes")

        await kind.start_waiting(minutes=16)
        await kind.pass_()

        await _expect(kind, "asleep", "after a wait of 16 minutes")
        assert not kind.storage.computes, f"{kind.label} sleeps with its compute"
        if kind.keeps_volume:
            assert volumes, f"{kind.label} had no volume"
        assert set(kind.storage.volumes) == volumes, (
            f"{kind.label}: its volume did not stay"
        )

    @pytest.mark.asyncio
    async def test_unfinished_work_keeps_it_awake(self, kind):
        """Rule 4."""
        assert kind.holds, f"{kind.label} names no unfinished work"
        await kind.start_waiting(minutes=LONG)
        for name in kind.holds:
            await kind.hold(name)
            await kind.pass_()
            await _expect(kind, "awake", f"with unfinished work: {name}")
            await kind.finish(name)

        await kind.pass_()

        await _expect(kind, "asleep", "after the last unfinished work ended")

    @pytest.mark.asyncio
    async def test_the_clock_starts_at_the_last_access(self, kind):
        """Rule 2."""
        await kind.start_waiting(minutes=LONG)
        await kind.connect()
        await kind.disconnect(minutes_ago=5)
        await kind.pass_()
        await _expect(kind, "awake", "5 minutes after the last connection")

        await kind.disconnect(minutes_ago=16)
        await kind.pass_()

        await _expect(kind, "asleep", "16 minutes after the last connection")

    @pytest.mark.asyncio
    async def test_an_open_connection_keeps_it_awake(self, kind):
        """Rule 4."""
        await kind.start_waiting(minutes=LONG)
        await kind.connect()

        await kind.pass_()

        await _expect(kind, "awake", "while a person is connected")

    @pytest.mark.asyncio
    async def test_files_survive(self, kind):
        """Rule 5. The snapshot store holds an older file all the time; a wake
        must bring the newest one."""
        await kind.write(FILE, "A")
        await _fall_asleep(kind)
        await _wake_with(kind, "A")

        await kind.write(FILE, "B")
        assert (kind.storage.archive or {}).get(FILE) == "A", (
            f"{kind.label}: no older archive to tell the files apart"
        )
        await _fall_asleep(kind)
        if kind.keeps_volume:
            assert (kind.storage.archive or {}).get(FILE) == "A", (
                f"{kind.label}: the archive changed although the volume stayed"
            )

        await _wake_with(kind, "B")

    @pytest.mark.asyncio
    async def test_a_reply_before_the_stop_wins(self, kind):
        """Rule 6."""
        await _write_over_an_older_one(kind, "A")
        await kind.start_waiting(minutes=LONG)
        created = await kind.computes_created()
        kind.cut("before_stop", then=kind.reply)

        await kind.pass_()

        _expect_the_cut(kind, "before the stop")
        await _expect(kind, "awake", "after a reply before the stop")
        await kind.settle()
        await _expect(kind, "awake", "after a reply before the stop, later")
        await _expect_file(kind, "A", "after a reply before the stop")
        await _expect_created(kind, created, "after a reply before the stop")
        await _expect_work_starts(kind, 1, "for one reply before the stop")

    @pytest.mark.asyncio
    async def test_a_reply_after_the_stop_is_kept(self, kind):
        """Rule 6."""
        await _write_over_an_older_one(kind, "A")
        await kind.start_waiting(minutes=LONG)
        kind.cut("after_stop", then=kind.reply)

        await kind.pass_()
        _expect_the_cut(kind, "after the stop")
        await kind.settle()

        await _expect(kind, "awake", "after a reply during the sleep")
        await _expect_file(kind, "A", "after a reply during the sleep")
        await _expect_work_starts(kind, 1, "for one reply during the sleep")

    @pytest.mark.asyncio
    async def test_opening_wakes_without_work(self, kind):
        """Rule 8."""
        await _write_over_an_older_one(kind, "A")
        await _fall_asleep(kind)

        await kind.connect()
        await kind.settle()

        await _expect(kind, "awake", "after a person opened it")
        await _expect_file(kind, "A", "after a person opened it")
        await _expect_work_starts(kind, 0, "although nobody asked for work")

    @pytest.mark.asyncio
    async def test_a_reply_wakes_and_work_goes_on(self, kind):
        """Rule 8."""
        await _write_over_an_older_one(kind, "A")
        await _fall_asleep(kind)

        await _wake_with(kind, "A")

        await _expect_work_starts(kind, 1, "for one reply")

    @pytest.mark.asyncio
    async def test_two_wakes_make_one_compute(self, kind):
        await _fall_asleep(kind)
        created = await kind.computes_created()

        await asyncio.gather(kind.connect(), kind.reply())
        await kind.settle()

        await _expect(kind, "awake", "after two wakes at once")
        await _expect_created(kind, created + 1, "after two wakes at once")

    @pytest.mark.asyncio
    async def test_a_restart_during_sleep_loses_nothing(self, kind):
        """Rule 7."""
        await _write_over_an_older_one(kind, "A")
        await kind.start_waiting(minutes=LONG)
        kind.cut("after_stop")
        await kind.pass_()
        _expect_the_cut(kind, "after the stop")
        assert await kind.state() != "awake", (
            f"{kind.label} is shown awake although its work is stopped"
        )
        assert kind.storage.computes, f"{kind.label}: the stop took its compute"
        await kind.restart()
        kind.cut("after_delete")
        await kind.pass_()
        _expect_the_cut(kind, "after the delete")
        assert not kind.storage.computes, f"{kind.label}: its compute is still there"
        await kind.restart()

        await kind.pass_()

        await _expect(kind, "asleep", "after two restarts and a pass")
        await _wake_with(kind, "A")

    @pytest.mark.asyncio
    async def test_a_restart_during_wake_loses_nothing(self, kind):
        """Rule 7."""
        await _write_over_an_older_one(kind, "A")
        await _fall_asleep(kind)
        created = await kind.computes_created()
        # Before the reply: a kind may start its wake with it.
        kind.cut("during_wake")
        await kind.reply()
        await kind.settle()
        _expect_the_cut(kind, "during the wake")
        assert await kind.state() != "awake", f"{kind.label} is awake without a compute"
        await _expect_created(kind, created + 1, "when the wake was cut off")

        await kind.restart()
        await kind.settle()

        await _expect(kind, "awake", "after a restart during the wake")
        await _expect_file(kind, "A", "after a restart during the wake")
        await _expect_created(kind, created + 1, "after a restart during the wake")

    @pytest.mark.asyncio
    async def test_a_failed_sleep_is_visible_and_loses_nothing(self, kind, caplog):
        """Rule 10."""
        await _write_over_an_older_one(kind, "A")
        await kind.start_waiting(minutes=LONG)
        kind.break_sleep()

        for _ in range(kind.failures_before_attention):
            await kind.pass_()

        found = await kind.state()
        warnings = _warnings(caplog, kind)
        assert found == "needs_attention" or (
            found == "awake" and len(warnings) == 1
        ), f"{kind.label} is {found} after a failed sleep, and said {warnings}"
        assert "A" in _kept(kind), f"{kind.label}: a failed sleep lost the file"

        kind.mend()
        await _fall_asleep(kind)
        await _wake_with(kind, "A")

    @pytest.mark.asyncio
    async def test_a_failed_wake_leaves_it_asleep(self, kind):
        """Rules 9 and 13."""
        await _write_over_an_older_one(kind, "A")
        await _fall_asleep(kind)
        before = _snapshot(kind.storage)
        kind.break_wake()

        await kind.reply()
        await kind.settle()

        assert await kind.state() != "awake", f"{kind.label}: the wake did not fail"
        assert _snapshot(kind.storage) == before, (
            f"{kind.label}: a failed wake changed the saved files"
        )
        kind.mend()
        await kind.settle()
        await _expect(kind, "awake", "once a compute starts again")
        await _expect_file(kind, "A", "once a compute starts again")

    @pytest.mark.asyncio
    async def test_a_missing_volume_stops_the_wake(self, kind, caplog):
        """Decision D6: stop and say so."""
        if not kind.keeps_volume:
            pytest.skip(f"{kind.label}: it has no volume to lose")
        await _write_over_an_older_one(kind, "A")
        await _fall_asleep(kind)
        created = await kind.computes_created()
        kind.lose_volume()
        caplog.clear()

        await kind.reply()
        await kind.settle()

        assert await kind.state() != "awake", (
            f"{kind.label} woke although its volume is gone"
        )
        assert await kind.reason() is not None, f"{kind.label} does not say why"
        await _expect_created(kind, created, "although the volume is gone")
        warnings = _warnings(caplog, kind)
        assert len(warnings) == 1, f"{kind.label} said {warnings}"
        with _not_refused(kind, "Delete without its volume"):
            await kind.delete()
        left = await kind.left_behind()
        assert left == set(), f"{kind.label} left {left} after Delete"

    @pytest.mark.asyncio
    async def test_end_while_asleep(self, kind):
        """The files stay for a resume or an administrator."""
        await _write_over_an_older_one(kind, "A")
        await _fall_asleep(kind)

        with _not_refused(kind, "End while asleep"):
            await kind.end()

        left = await kind.left_behind()
        assert left and "compute" not in left, f"{kind.label} left {left} after End"
        assert "A" in _kept(kind), f"{kind.label}: End while asleep lost the file"

    @pytest.mark.asyncio
    async def test_delete_while_asleep(self, kind):
        await _write_over_an_older_one(kind, "A")
        await _fall_asleep(kind)

        with _not_refused(kind, "Delete while asleep"):
            await kind.delete()

        left = await kind.left_behind()
        assert left == set(), f"{kind.label} left {left} after Delete"

    @pytest.mark.asyncio
    async def test_switched_off_it_still_wakes(self, kind):
        """Rule 12."""
        await _write_over_an_older_one(kind, "A")
        await kind.start_waiting(minutes=LONG)
        kind.switch(False)
        await kind.pass_()
        await _expect(kind, "awake", "with the switch off")

        kind.switch(True)
        await kind.pass_()
        await _expect(kind, "asleep", "with the switch on again")
        kind.switch(False)

        await _wake_with(kind, "A")
