"""The personal memory service: write path, recovery, history, eligibility.

personal_memory.md §4.1 and §7 WP1. The forge is ``tests/_forge_fake.py``,
which answers as Gitea 1.22.6 did in the k3d probe; the store is an
in-memory stand-in with the same conditional mirror write as the real one
(the real one is proven in ``test_personal_memory_real_postgres.py``).
"""

from __future__ import annotations

from datetime import date
from types import SimpleNamespace

import pytest

import shared.personal_memory as lines
from orchestrator.services import personal_memory as pm
from shared.personal_memory import Operation, Refused
from tests._forge_fake import ForgeFake, blob_id

USER = "11111111-1111-1111-1111-111111111111"
PROJECT = "22222222-2222-2222-2222-222222222222"
REPO_ID = "33333333-3333-3333-3333-333333333333"
VAULT = "project-22222222-knowledge"
PATH = pm.MEMORY_PATH
TODAY = date(2026, 11, 23)
D = TODAY.isoformat()


class Store:
    """The store methods the service and ``resolve_kb_repo`` call."""

    def __init__(self) -> None:
        self.memories: dict[str, dict] = {}
        self.eligibility = {
            "project_id": PROJECT,
            "is_default": True,
            "members": 1,
            "owner": True,
            "sharers": 0,
            "user": {"id": USER, "default_project_id": PROJECT, "is_approved": True},
        }
        self.repositories = {
            "knowledge": [
                {
                    "id": REPO_ID,
                    "name": VAULT,
                    "repo_url": f"http://srw-gitea:3000/srw-admin/{VAULT}.git",
                    "branch": "main",
                    "is_managed": True,
                }
            ],
            "jobs": [],
        }
        self.native_config: dict = {}

    async def personal_memory_eligibility(self, user_id):
        return self.eligibility

    async def get_project_repositories(self, project_id, role=None):
        return list(self.repositories.get(role, []))

    async def get_native_project_kb_datasource_ref(self, project_id):
        return {"id": "ds", "config": self.native_config}

    async def get_user_memory(self, user_id):
        row = self.memories.get(user_id)
        return dict(row) if row else None

    async def write_user_memory(self, user_id, *, expected_blob, **fields):
        row = self.memories.get(user_id)
        if row is not None and row.get("blob_sha") != expected_blob:
            return False
        if row is None and expected_blob is not None:
            return False
        merged = {"paused": False, "last_writer": None, **(row or {})}
        writer = fields.pop("last_writer")
        merged.update(fields)
        if writer is not None:
            merged["last_writer"] = writer
        self.memories[user_id] = merged
        return True

    async def set_user_memory_paused(self, user_id, paused):
        row = self.memories.setdefault(
            user_id, {"content": "", "blob_sha": None, "commit_sha": None}
        )
        row["paused"] = paused
        return paused


class Clock:
    def __init__(self) -> None:
        self.now = 0.0
        self.slept: list[float] = []

    def monotonic(self) -> float:
        return self.now

    async def sleep(self, seconds: float) -> None:
        self.slept.append(seconds)
        self.now += seconds


@pytest.fixture
def world():
    store, forge, clock = Store(), ForgeFake(), Clock()
    forge.add_repo(VAULT)
    scheduled: list[dict] = []
    deps = pm.PersonalMemoryDependencies(
        store=store,
        forge=forge,
        enabled=lambda: True,
        schedule_vault=scheduled.append,
        today=lambda: TODAY,
        sleep=clock.sleep,
        jitter=lambda: 0.5,
        monotonic=clock.monotonic,
    )
    return SimpleNamespace(
        store=store, forge=forge, clock=clock, deps=deps, scheduled=scheduled
    )


def add(text, section=None):
    return Operation("add", text=text, section=section)


async def save(world, *ops, writer="agent", **kw):
    return await pm.edit(USER, list(ops), writer=writer, deps=world.deps, **kw)


def mirror(world) -> dict:
    return world.store.memories[USER]


class TestWritePath:
    @pytest.mark.asyncio
    async def test_a_first_save_creates_the_file_and_the_mirror(self, world):
        saved = await save(world, add("Uses pnpm"), session_id="t-1", seq=7)

        text = world.forge.text(VAULT, PATH)
        assert text == f"## How they want things done\n- Uses pnpm ({D})\n"
        assert world.forge.commit_calls[0]["sha"] is None, "create, never update"
        assert world.forge.log(VAULT, PATH)[0] == (
            "memory: agent add\n\nSession: t-1\nSeq: 7"
        )
        row = mirror(world)
        assert row["content"] == text and row["blob_sha"] == blob_id(text)
        assert row["repository_id"] == REPO_ID and row["last_writer"] == "agent"
        assert saved.text.startswith("Saved. Your notes have 1 of 200 lines.")

    @pytest.mark.asyncio
    async def test_a_refusal_is_read_again_and_the_change_applied_again(self, world):
        await save(world, add("Uses pnpm"))
        outside = world.forge.text(VAULT, PATH) + f"- Edited in the forge ({D})\n"
        world.forge.write_outside(VAULT, PATH, outside)

        await save(world, add("Answers in German"))

        text = world.forge.text(VAULT, PATH)
        assert "Edited in the forge" in text and "Answers in German" in text
        assert [c["sha"] is None for c in world.forge.commit_calls] == [
            True,
            False,
            False,
        ]
        assert mirror(world)["content"] == text

    @pytest.mark.asyncio
    async def test_a_collision_with_the_file_unchanged_is_retried_after_a_pause(
        self, world
    ):
        world.forge.script("collide")
        await save(world, add("Uses pnpm"))

        assert "Uses pnpm" in world.forge.text(VAULT, PATH)
        assert world.clock.slept == [pytest.approx(0.6)]
        assert all(0.2 <= s <= 1.0 for s in world.clock.slept)

    @pytest.mark.asyncio
    async def test_a_collision_on_an_update_is_retried_after_a_pause_too(self, world):
        await save(world, add("Uses pnpm"))
        world.forge.script("collide", "collide")
        await save(world, add("Answers in German"))

        assert "Answers in German" in world.forge.text(VAULT, PATH)
        assert world.clock.slept == [pytest.approx(0.6), pytest.approx(0.6)]
        assert len(world.forge.commit_calls) == 4

    @pytest.mark.asyncio
    async def test_a_500_after_which_the_file_changed_starts_over(self, world):
        await save(world, add("Uses pnpm"))
        original = world.forge.commit_text_file

        async def raced(*args, **kwargs):
            world.forge.commit_text_file = original
            world.forge.write_outside(
                VAULT,
                PATH,
                world.forge.text(VAULT, PATH) + "- Someone else (2026-11-01)\n",
            )
            return pm_commit_unknown()

        world.forge.commit_text_file = raced
        await save(world, add("Answers in German"))

        text = world.forge.text(VAULT, PATH)
        assert "Someone else" in text and "Answers in German" in text
        assert world.clock.slept == [], "a changed file is not a collision"

    @pytest.mark.asyncio
    async def test_a_lost_answer_with_the_file_at_the_target_is_a_success(self, world):
        world.forge.script("lose_answer")
        saved = await save(world, add("Uses pnpm"))

        assert len(world.forge.log(VAULT, PATH)) == 1, "not committed twice"
        assert mirror(world)["content"] == world.forge.text(VAULT, PATH)
        assert saved.edit.added == (f"- Uses pnpm ({D})",)

    @pytest.mark.asyncio
    async def test_a_lost_answer_on_a_remove_is_not_reported_as_no_match(self, world):
        await save(world, add("Uses pnpm"), add("Answers in German"))
        world.forge.script("lose_answer")

        saved = await save(world, Operation("remove", line="German"))

        assert "German" not in world.forge.text(VAULT, PATH)
        assert saved.edit.removed == (f"- Answers in German ({D})",)
        assert saved.text.startswith("Saved.")

    @pytest.mark.asyncio
    async def test_four_attempts_then_not_saved(self, world):
        world.forge.script("collide", "collide", "collide", "collide", "ok")
        with pytest.raises(pm.NotSaved):
            await save(world, add("Uses pnpm"))
        assert len(world.forge.commit_calls) == 4
        assert world.forge.text(VAULT, PATH) is None
        assert USER not in world.store.memories

    @pytest.mark.asyncio
    async def test_the_time_budget_ends_a_save(self, world, monkeypatch):
        async def slow_sleep(seconds):
            world.clock.now += 15.0

        world.deps.sleep = slow_sleep
        world.forge.script("collide", "collide", "ok")
        with pytest.raises(pm.NotSaved):
            await save(world, add("Uses pnpm"))
        assert len(world.forge.commit_calls) == 2

    @pytest.mark.asyncio
    async def test_a_forge_that_does_not_answer_saves_nothing_and_queues_nothing(
        self, world
    ):
        await save(world, add("Uses pnpm"))
        world.forge.down = True
        with pytest.raises(pm.NotSaved):
            await save(world, add("Answers in German"))
        world.forge.down = False
        assert "German" not in world.forge.text(VAULT, PATH)

    @pytest.mark.asyncio
    async def test_a_mirror_write_on_a_moved_blob_does_nothing(self, world):
        await save(world, add("Uses pnpm"))
        before = dict(mirror(world))
        written = await world.store.write_user_memory(
            USER,
            expected_blob="0" * 40,
            content="stale",
            blob_sha="1" * 40,
            commit_sha=None,
            repository_id=REPO_ID,
            branch="main",
            last_writer="agent",
        )
        assert written is False and mirror(world) == before

    @pytest.mark.asyncio
    async def test_a_line_already_there_makes_no_commit(self, world):
        await save(world, add("Uses pnpm"))
        saved = await save(world, add("uses PNPM"))
        assert saved.text == lines.NOTHING_CHANGED
        assert len(world.forge.commit_calls) == 1

    @pytest.mark.asyncio
    async def test_a_refused_edit_never_reaches_the_forge(self, world):
        with pytest.raises(Refused):
            await save(world, Operation("remove", line="coffee"))
        assert world.forge.commit_calls == []

    @pytest.mark.asyncio
    async def test_several_operations_are_one_commit(self, world):
        await save(world, add("Uses pnpm"), add("Answers in German"), add("x"))
        assert len(world.forge.commit_calls) == 1
        assert world.forge.log(VAULT, PATH)[0].startswith("memory: agent edit")

    @pytest.mark.asyncio
    async def test_a_page_edit_on_a_stale_version_is_refused_with_the_note(self, world):
        await save(world, add("Uses pnpm"))
        with pytest.raises(pm.StaleBase) as exc:
            await save(
                world, add("x"), writer="user", base_blob="0" * 40, check_base=True
            )
        assert "Uses pnpm" in exc.value.note.content
        ok = await save(
            world,
            add("x"),
            writer="user",
            base_blob=mirror(world)["blob_sha"],
            check_base=True,
        )
        assert "- x (" in ok.note.content


def pm_commit_unknown():
    from orchestrator.services.gitea import FileCommit

    return FileCommit("unknown", detail="status 500")


class TestRecovery:
    @pytest.mark.asyncio
    async def test_git_wins_while_the_mirrors_commit_is_in_the_repository(self, world):
        await save(world, add("Uses pnpm"))
        world.forge.write_outside(VAULT, PATH, "## About the user\n- Edited by hand\n")

        note = await pm.open_page(USER, world.deps)

        assert note.content == "## About the user\n- Edited by hand\n"
        assert mirror(world)["blob_sha"] == blob_id(note.content)
        assert len(world.forge.commit_calls) == 1, "git wins without a commit"

    @pytest.mark.asyncio
    async def test_the_mirror_wins_after_the_repository_was_recreated(self, world):
        await save(world, add("Uses pnpm"))
        kept = mirror(world)["content"]
        world.forge.recreate(VAULT)

        note = await pm.open_page(USER, world.deps)

        assert note.content == kept
        assert world.forge.text(VAULT, PATH) == kept
        assert world.forge.log(VAULT, PATH)[0] == "memory: system restore"
        assert mirror(world)["last_writer"] == "system"

    @pytest.mark.asyncio
    async def test_the_mirror_wins_after_a_branch_change(self, world):
        await save(world, add("Uses pnpm"))
        kept = mirror(world)["content"]
        # The vault now names a branch whose history does not hold the note.
        world.store.repositories["knowledge"][0]["branch"] = "other"
        world.forge.recreate(VAULT)
        world.forge.repos[VAULT].branch = "other"

        note = await pm.open_page(USER, world.deps)

        assert note.content == kept and mirror(world)["branch"] == "other"
        assert world.forge.log(VAULT, PATH)[0] == "memory: system restore"

    @pytest.mark.asyncio
    async def test_the_same_text_in_another_place_only_moves_the_pointers(self, world):
        await save(world, add("Uses pnpm"))
        world.store.repositories["knowledge"][0]["branch"] = "other"
        world.forge.repos[VAULT].branch = "other"

        note = await pm.open_page(USER, world.deps)

        assert "Uses pnpm" in note.content and mirror(world)["branch"] == "other"
        assert len(world.forge.commit_calls) == 1, "no commit for the same text"

    @pytest.mark.asyncio
    async def test_a_missing_file_with_a_non_empty_mirror_is_unavailable(self, world):
        await save(world, add("Uses pnpm"))
        world.forge.write_outside(VAULT, PATH, None)

        note = await pm.open_page(USER, world.deps)
        assert note.available is False and note.reason == "file_missing"
        assert "Uses pnpm" in note.content, "never shown as empty"
        with pytest.raises(pm.MemoryUnavailable):
            await save(world, add("Answers in German"))

        restored = await pm.restore(USER, None, deps=world.deps)
        assert world.forge.text(VAULT, PATH) == restored.content
        assert (await pm.open_page(USER, world.deps)).available

    @pytest.mark.asyncio
    async def test_the_mirror_is_served_when_the_forge_is_down(self, world):
        await save(world, add("Uses pnpm"))
        world.forge.down = True
        note = await pm.open_page(USER, world.deps)
        assert note.available and "Uses pnpm" in note.content

    @pytest.mark.asyncio
    async def test_a_file_made_before_the_mirror_is_adopted(self, world):
        world.forge.write_outside(VAULT, PATH, "## Where things are\n- Thesis repo\n")
        note = await pm.open_page(USER, world.deps)
        assert "Thesis repo" in note.content
        await save(world, add("Uses pnpm"))
        assert "Thesis repo" in world.forge.text(VAULT, PATH)

    @pytest.mark.asyncio
    async def test_an_unreadable_file_is_unavailable(self, world):
        await save(world, add("Uses pnpm"))
        world.forge.write_outside(VAULT, PATH, "\x00BINARY")
        note = await pm.open_page(USER, world.deps)
        assert note.available is False and note.reason == "file_unreadable"


class TestOverCapFile:
    @pytest.mark.asyncio
    async def test_adds_are_refused_and_nothing_shortens_the_file(
        self, world, monkeypatch
    ):
        monkeypatch.setattr(lines, "MAX_LINES", 3)
        outside = "".join(f"- line {n} (2026-01-01)\n" for n in range(5))
        world.forge.write_outside(VAULT, PATH, outside)
        await pm.open_page(USER, world.deps)

        with pytest.raises(Refused) as exc:
            await save(world, add("more"))
        assert exc.value.case == "full"
        assert world.forge.text(VAULT, PATH) == outside

        await save(world, Operation("remove", line="line 4"))
        await save(world, Operation("replace", line="line 0", text="line zero"))
        assert lines.usage(world.forge.text(VAULT, PATH))[0] == 4


class TestHistoryAndRestore:
    @pytest.mark.asyncio
    async def test_history_reads_the_commit_messages(self, world):
        await save(world, add("Uses pnpm"), session_id="t-1", seq=3)
        await save(world, add("Answers in German"), writer="user")
        world.forge.write_outside(VAULT, PATH, world.forge.text(VAULT, PATH) + "- x\n")

        entries = await pm.history(USER, page=1, deps=world.deps)

        assert [(e["writer"], e["action"], e["outside"]) for e in entries] == [
            (None, None, True),
            ("user", "add", False),
            ("agent", "add", False),
        ]
        assert entries[2]["session_id"] == "t-1" and entries[2]["seq"] == 3

    @pytest.mark.asyncio
    async def test_a_version_can_be_read_and_restored(self, world):
        await save(world, add("Uses pnpm"))
        first = (await pm.history(USER, page=1, deps=world.deps))[0]["commit"]
        await save(world, Operation("replace", line="pnpm", text="Uses npm"))

        assert "Uses pnpm" in await pm.version(USER, first, deps=world.deps)
        assert await pm.version(USER, "f" * 40, deps=world.deps) is None
        assert await pm.version(USER, "not-a-sha", deps=world.deps) is None

        note = await pm.restore(USER, first, deps=world.deps)
        assert "Uses pnpm" in note.content and "npm (" not in note.content.replace(
            "pnpm", ""
        )
        assert world.forge.log(VAULT, PATH)[0] == "memory: user restore"

    @pytest.mark.asyncio
    async def test_delete_all_removes_the_file_and_empties_the_mirror(self, world):
        await save(world, add("Uses pnpm"))
        note = await pm.clear(USER, deps=world.deps)

        assert note.content == "" and world.forge.text(VAULT, PATH) is None
        assert mirror(world)["blob_sha"] is None
        assert world.forge.log(VAULT, PATH)[0] == "memory: user clear"
        assert len(await pm.history(USER, page=1, deps=world.deps)) == 2

        await save(world, add("Starts again"))
        assert world.forge.commit_calls[-1]["sha"] is None

    @pytest.mark.asyncio
    async def test_pause_is_kept_beside_the_note(self, world):
        await save(world, add("Uses pnpm"))
        assert await pm.set_paused(USER, True, deps=world.deps) is True
        note = await pm.read(USER, world.deps)
        assert note.paused and "Uses pnpm" in note.content


class TestEligibility:
    @pytest.mark.asyncio
    async def test_an_eligible_user_gets_their_vault(self, world):
        found = await pm.eligibility(USER, world.deps)
        assert found.ok
        assert found.vault == pm.Vault(REPO_ID, VAULT, "main")

    @pytest.mark.parametrize(
        "change,reason",
        [
            (lambda w: setattr(w.deps, "enabled", lambda: False), "switched_off"),
            (
                lambda w: w.store.eligibility.update(is_default=False),
                "no_personal_project",
            ),
            (
                lambda w: w.store.eligibility.update(project_id=None),
                "no_personal_project",
            ),
            (lambda w: w.store.eligibility.update(members=2), "other_members"),
            (lambda w: w.store.eligibility.update(owner=False), "other_members"),
            (lambda w: w.store.eligibility.update(sharers=1), "shared_default_project"),
            (
                lambda w: w.store.repositories.update(
                    knowledge=[],
                    jobs=[
                        {
                            "id": "j",
                            "name": "legacy",
                            "repo_url": "",
                            "is_managed": True,
                        }
                    ],
                ),
                "legacy_vault",
            ),
            (lambda w: w.store.native_config.update(forge="github"), "foreign_vault"),
            (
                lambda w: w.store.repositories["knowledge"][0].update(is_managed=False),
                "foreign_vault",
            ),
        ],
    )
    @pytest.mark.asyncio
    async def test_each_rule_refuses(self, world, change, reason):
        change(world)
        found = await pm.eligibility(USER, world.deps)
        assert found.reason == reason
        with pytest.raises(pm.MemoryUnavailable) as exc:
            await save(world, add("x"))
        assert exc.value.reason == reason
        assert world.forge.commit_calls == []

    @pytest.mark.asyncio
    async def test_a_missing_vault_is_handed_to_the_ensure(self, world):
        world.store.repositories["knowledge"] = []
        found = await pm.eligibility(USER, world.deps)
        assert found.reason == "no_vault"
        assert world.scheduled and world.scheduled[0]["id"] == USER

    @pytest.mark.asyncio
    async def test_the_forge_is_not_part_of_eligibility(self, world):
        world.forge.down = True
        world.forge.is_initialized = False
        assert (await pm.eligibility(USER, world.deps)).ok
        assert world.forge.reads == 0
        assert (await pm.read(USER, world.deps)).available


class TestCommitMessages:
    def test_the_message_names_writer_action_session_and_seq_only(self):
        assert pm.commit_message("review", "edit", session_id="t", seq=4) == (
            "memory: review edit\n\nSession: t\nSeq: 4"
        )
        assert pm.commit_message("user", "clear") == "memory: user clear"
        with pytest.raises(ValueError):
            pm.commit_message("someone", "add")

    def test_parsing_tells_srw_commits_from_others(self):
        assert pm.parse_commit_message(
            "memory: agent remove\n\nSession: s\nSeq: 2"
        ) == {
            "writer": "agent",
            "action": "remove",
            "session_id": "s",
            "seq": 2,
            "outside": False,
        }
        assert pm.parse_commit_message("Update MEMORY.md")["outside"] is True
