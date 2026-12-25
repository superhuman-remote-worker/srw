"""The installation's two voices (browser_live_talk.md §4.11 "Which voice counts"),
on a real store: who may stand there, what Admin → Defaults is told of them, and
that the primary voice speaks only where nobody chose one.
"""

from __future__ import annotations

import json
from types import SimpleNamespace
from uuid import uuid4

import pytest
import pytest_asyncio

from orchestrator.seed import llm_config
from orchestrator.services.live.line_voices import DEFAULT_KINDS
from tests.test_live_start_postgres import (  # noqa: F401 (fixtures)
    KEY,
    VOICE,
    db,
    desk,
    gateway,
    pg,
)
from tests.test_live_voices_postgres import (  # noqa: F401 (fixtures)
    CALM,
    GPT,
    KNOWS,
    OTHER_GPT,
    QUICK,
    SECOND,
    _catalog,
    _elsewhere,
    _inline,
    _receptionist_like,
    _voice,
    room,
)

DEFAULTS = "/api/admin/providers/defaults"


@pytest_asyncio.fixture
async def office(room):  # noqa: F811
    """The admin's side: setting and reading the two voices."""
    admin = await room.desk.token(await room.desk.person(admin=True), "admin")

    async def put(kind: str, who=None, **body):
        return await room.desk.client.put(
            f"{DEFAULTS}/{kind}", json=body, headers=who or admin
        )

    async def read(path: str = "", who=None):
        answer = await room.desk.client.get(DEFAULTS + path, headers=who or admin)
        assert answer.status_code == 200, answer.text
        return answer.json()

    async def choose(kind: str = "live_voice", **body) -> None:
        answer = await put(kind, **body)
        assert answer.status_code == 200, answer.text

    async def shared(config: dict | None = None, **over) -> dict:
        return await room.stored(config or _voice(), is_global=True, **over)

    yield SimpleNamespace(
        room=room, put=put, read=read, choose=choose, shared=shared, admin=admin
    )
    for kind in DEFAULT_KINDS:
        await choose(kind, model="")


class TestWhoMayStandThere:
    @pytest.mark.asyncio
    async def test_a_model_or_a_shared_voice_and_what_the_page_reads(self, office):
        assert await office.read("/live-voices") == {
            "live_voice": None,
            "live_voice_fallback": None,
            "backup_helped_7_days": 0,
        }
        row = await office.shared(display_name="Calm 8H")
        answer = await office.put("live_voice", expert=str(row["id"]))
        assert answer.json() == {
            "kind": "live_voice",
            "model": None,
            "expert": str(row["id"]),
        }
        await office.choose("live_voice_fallback", model=SECOND)
        shown = await office.read("/live-voices")
        # Which lines it helps: test_an_admin_sees_which_lines_the_backup_helps.
        assert shown["live_voice_fallback"].pop("lines")
        assert shown == {
            "live_voice": {
                "model": None,
                "expert": str(row["id"]),
                "name": "Calm 8H",
                "problem": None,
            },
            "live_voice_fallback": {
                "model": SECOND,
                "expert": None,
                "name": SECOND,
                "problem": None,
            },
            "backup_helped_7_days": 0,
        }
        # The list of all kinds is about models.
        plain = await office.read()
        assert (plain["live_voice"], plain["live_voice_fallback"]) == (None, SECOND)
        await office.choose(model="")
        assert (await office.read("/live-voices"))["live_voice"] is None

    @pytest.mark.asyncio
    async def test_one_that_stopped_working_is_shown_with_its_reason(self, office):
        row = await office.shared(display_name="Calm 8J")
        await office.choose(expert=str(row["id"]))
        await office.choose("live_voice_fallback", model=SECOND)
        await _catalog(office.room.desk, SECOND, enabled=False)
        shown = await office.read("/live-voices")
        assert shown["live_voice"]["name"] == "Calm 8J"
        for kind in DEFAULT_KINDS:
            assert f"{SECOND!r} is switched off" in shown[kind]["problem"]
        await office.room.db.execute("DELETE FROM experts WHERE id = $1", row["id"])
        gone = (await office.read("/live-voices"))["live_voice"]
        assert (gone["name"], gone["problem"]) == (None, "The voice does not exist")

    @pytest.mark.asyncio
    @pytest.mark.parametrize("kind", DEFAULT_KINDS)
    async def test_what_not_everybody_can_use_is_refused(self, office, kind):
        private = await office.room.stored(_voice(), display_name="Mine 4K")
        clerk = await office.shared({"phases": True, **_receptionist_like("Pool")})
        quiet = await office.shared(display_name="Calm 8M")
        models = office.room.db
        row = await models.find_model_by_model_id(SECOND)
        for voice, words in (
            (str(private["id"]), "'Mine 4K' is not shared with everybody"),
            (str(clerk["id"]), "is an ordinary expert and no voice"),
            (str(uuid4()), "does not exist"),
            ("no-id", "does not exist"),
        ):
            refused = await office.put(kind, expert=voice)
            assert refused.status_code == 400, refused.text
            assert words in refused.json()["detail"]
        await models.execute(
            "UPDATE models SET access = 'restricted' WHERE id = $1::uuid",
            str(row["id"]),
        )
        refused = await office.put(kind, expert=str(quiet["id"]))
        assert refused.status_code == 400
        assert "is not available to everybody" in refused.json()["detail"]
        assert (await office.put(kind, model=SECOND)).status_code == 400
        assert (await office.read("/live-voices"))[kind] is None

    @pytest.mark.asyncio
    async def test_the_words_of_the_request(self, office):
        row = str((await office.shared())["id"])
        for body in ({}, {"model": SECOND, "expert": row}, {"expert": ""}):
            assert (await office.put("live_voice", **body)).status_code == 422
        other = await office.put("tts", expert=row)
        assert other.status_code == 400
        assert "only live_voice and live_voice_fallback" in other.json()["detail"]
        nobody = await office.room.desk.token(await office.room.desk.person(), "admin")
        assert (await office.put("live_voice", nobody, expert=row)).status_code == 403
        answer = await office.room.desk.client.get(
            f"{DEFAULTS}/live-voices", headers=nobody
        )
        assert answer.status_code == 403

    @pytest.mark.asyncio
    async def test_an_admin_sees_which_lines_the_backup_helps(self, office):
        """A line has the key and the address of one engine only."""
        place = office.room.desk
        lines = {"gateway": place.connector, "openai": await place.line(GPT)}

        async def helps(**value) -> dict[str, tuple]:
            await office.choose("live_voice_fallback", **value)
            shown = (await office.read("/live-voices"))["live_voice_fallback"]["lines"]
            rows = {row["id"]: row for row in shown}
            found = {name: rows[line] for name, line in lines.items()}
            stored = await place.db.get_datasource(place.connector)
            assert found["gateway"]["name"] == stored["name"]
            return {k: (row["helps"], row["problem"]) for k, row in found.items()}

        own = await helps(model=SECOND)
        assert own["gateway"] == ("always", None)
        # A talk from a page can begin on the other line, a phone call cannot.
        assert own["openai"][0] == "start"
        assert own["openai"][1].startswith("Only in a talk from a page, and only if")
        assert "a line of the voice gateway too, such as 'line-" in own["openai"][1]
        settings = place.app.state.resources.settings
        settings.live_audio_socket_enabled = False
        closed = (await helps(model=SECOND))["openai"]
        assert closed[0] == "never" and "This line runs at OpenAI" in closed[1]
        settings.live_audio_socket_enabled = True

        gpt = await office.shared(_voice(model=GPT, voice="cedar"))
        other = await helps(expert=str(gpt["id"]))
        assert other["openai"] == ("start", None)
        assert other["gateway"][0] == "never"
        assert "needs a line at OpenAI" in other["gateway"][1]

        # Another version of the line's voice: a call keeps the line's, a talk from
        # a page does not, if the key is right for it.
        line = await place.db.find_model_by_model_id(GPT)
        plain = {"params_json": {"adapter": "openai-live"}}
        await _catalog(place, OTHER_GPT, endpoint=line["provider_ref"], **plain)
        assert (await helps(model=OTHER_GPT))["openai"] == (
            "start",
            "Only in a talk from a page: a phone call keeps the line's model, so the "
            "backup would be the same voice.",
        )
        await _catalog(place, OTHER_GPT, endpoint=await _elsewhere(place), **plain)
        nowhere = (await helps(model=OTHER_GPT))["openai"]
        assert nowhere[0] == "never" and "'elsewhere-" in nowhere[1]
        gpt = await office.shared(_voice(model=OTHER_GPT, voice="cedar"))
        elsewhere = (await helps(expert=str(gpt["id"])))["openai"]
        assert elsewhere[0] == "start"
        assert elsewhere[1].startswith("Only in a phone call. ")
        assert "'elsewhere-" in elsewhere[1]

        # What the line speaks with anyway, by itself or as the primary voice.
        same = "Talks on this line speak with it already"
        spoken = await helps(model=VOICE)
        assert spoken["gateway"][0] == "never" and spoken["openai"][0] == "start"
        assert (await helps(model=GPT))["openai"][1].startswith(same)
        await office.choose(model=SECOND)
        assert (await helps(model=SECOND))["gateway"][1].startswith(same)
        assert (await helps(model=VOICE))["gateway"] == ("always", None)

        await _catalog(place, SECOND, enabled=False)
        off = await helps(model=VOICE)
        assert off["gateway"][1].startswith(same)  # the primary is passed over

    @pytest.mark.asyncio
    async def test_a_voice_that_stands_there_is_not_deleted(self, office):
        row = str((await office.shared())["id"])
        await office.choose("live_voice_fallback", expert=row)
        path = f"/api/experts/{row}"
        refused = await office.room.desk.client.delete(path, headers=office.admin)
        assert refused.status_code == 409, refused.text
        assert refused.json()["detail"]["blockers"] == [
            {"type": "default", "id": "live_voice_fallback", "label": "Backup voice"}
        ]
        await office.choose("live_voice_fallback", model="")
        gone = await office.room.desk.client.delete(path, headers=office.admin)
        assert gone.status_code in (200, 204), gone.text

    @pytest.mark.asyncio
    async def test_the_seed_leaves_a_chosen_voice_alone(self, office):
        """A stored voice is no model, and Helm's default is only for a kind that
        has none."""
        row = str((await office.shared())["id"])
        await office.choose(expert=row)
        await llm_config._seed_defaults(
            office.room.db,
            {"live_voice": SECOND, "live_voice_fallback": SECOND},
            llm_config.SeedReport(),
        )
        shown = await office.read("/live-voices")
        assert shown["live_voice"]["expert"] == row
        assert shown["live_voice_fallback"]["model"] == SECOND


class TestThePrimaryVoice:
    @pytest.mark.asyncio
    async def test_it_speaks_where_nobody_chose_one(self, office):
        house = office.room
        clerk = await house.stored(
            {
                "phases": True,
                **_receptionist_like("Pool: 9", engine={"model": VOICE}, prompt=QUICK),
            }
        )
        experts = {"config_name": "worker_base", "expert_id": str(clerk["id"])}
        before = [(await house.talk()).blob, (await house.talk(**experts)).blob]
        named = await house.talk(voice=_inline(_voice(KNOWS, VOICE)))
        row = await office.shared(_voice(voice="de-7"), display_name="Calm 8N")
        await office.choose(expert=str(row["id"]))

        talk = await house.talk()
        assert talk.handoff["model"] == SECOND
        assert talk.handoff["accept"]["voice"] == "de-7"
        assert f"## How you speak\n{CALM}" in talk.text
        assert talk.live["engine_is_primary"] is True
        # Recorded with the job as a voice it names would be.
        stored = await house.db.get_expert_by_id(str(row["id"]))
        assert stored["manifest_uid"] in [
            entry.get("uid")
            for entry in (await house.execution(talk.id))["dependencies"]
        ]
        # The job's and the expert's own come first and freeze what they did.
        again = await house.talk(voice=_inline(_voice(KNOWS, VOICE)))
        own = await house.talk(**experts)
        for one, two in ((again.blob, named.blob), (own.blob, before[1])):
            one.pop("resolved_at"), two.pop("resolved_at")
            assert one == two
        assert stored["manifest_uid"] not in json.dumps(
            await house.execution(own.id), default=str
        )
        await office.choose(model="")
        after = (await house.talk()).blob
        after.pop("resolved_at"), before[0].pop("resolved_at")
        assert after == before[0]

    @pytest.mark.asyncio
    async def test_the_entrys_way_of_speaking_stays_with_a_bare_model(self, office):
        clerk = await office.room.stored(
            {"phases": True, **_receptionist_like("Pool: 9", prompt=QUICK)}
        )
        await office.choose(model=SECOND)
        talk = await office.room.talk(
            config_name="worker_base", expert_id=str(clerk["id"])
        )
        assert talk.handoff["model"] == SECOND and QUICK in talk.text

    @pytest.mark.asyncio
    async def test_one_that_does_not_fit_is_passed_over(self, office):
        """At OpenAI, at another gateway, switched off, restricted: the line keeps
        its own voice."""
        house = office.room
        line = await house.desk.line(GPT)
        await office.choose(model=SECOND)
        assert (await house.talk(connector=line)).handoff["model"] == GPT
        await _catalog(house.desk, SECOND, endpoint=await _elsewhere(house.desk))
        assert (await house.talk()).handoff["model"] == VOICE
        await _catalog(house.desk, SECOND, enabled=False)
        talk = await house.talk()
        assert talk.handoff["model"] == VOICE and "engine" not in talk.live
        await _catalog(house.desk, SECOND)
        assert (await house.talk()).handoff["model"] == SECOND

    @pytest.mark.asyncio
    async def test_an_expert_without_delegation_keeps_its_talks(self, office):
        """Naming a voice for such a job is refused, and a default is no choice
        of the job's."""
        config = {"phases": True, **_receptionist_like("Pool: 9")}
        config["delegation"], config["tools"] = {"enabled": False}, {}
        clerk = await office.room.stored(config)
        ask = {"config_name": "worker_base", "expert_id": str(clerk["id"])}
        assert (await office.room.talk(**ask)).handoff["model"] == VOICE
        await office.choose(model=SECOND)
        assert (await office.room.talk(**ask)).handoff["model"] == SECOND

    @pytest.mark.asyncio
    async def test_a_form_a_page_and_a_call_are_told_and_get_it(self, office):
        house = office.room
        row = await office.shared(display_name="Calm 8Q")
        await office.choose(expert=str(row["id"]))
        plain = (await house.automation()).json()
        assert plain["voice_if_none"] == {
            "from": "default",
            "name": "Calm 8Q",
            "model": SECOND,
            "problem": None,
        }
        started = await house.desk.start(plain["id"])
        assert started.status_code == 201, started.text
        [create] = house.desk.gateway.creates
        assert create["model"] == SECOND
        session = await house.desk.store.get(started.json()["session_id"])
        assert session["metadata"]["voice"] == {
            "id": str(row["id"]),
            "name": "Calm 8Q",
        }
        await house.ring(plain)
        assert house.desk.pod.handoffs[-1]["model"] == SECOND
