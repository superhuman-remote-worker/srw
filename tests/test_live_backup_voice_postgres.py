"""The backup voice (browser_live_talk.md §4.11 "When a voice fails"), on a real
store.

The matrix is the point: whatever breaks the voice of a talk, and whatever the
backup is worth, the end is a talk that goes on or a failed job with its reasons,
and the line is told to end the call. As in ``test_live_own_voices_postgres.py``
the gateway is SRW's own, without a pipeline; what it does with two voices in a
running talk is in ``test_voice_gateway_backup.py``, and here only what SRW makes
of its report.
"""

from __future__ import annotations

import json
from types import SimpleNamespace
from uuid import uuid4

import pytest
import pytest_asyncio

from orchestrator.services.live.exchange import EventsBody, LiveExchange, LivePod
from orchestrator.services.live.line_voices import DEFAULT_KINDS
from tests.test_live_direct_postgres import MODEL, direct  # noqa: F401 (fixture)
from tests.test_live_own_voices_postgres import (  # noqa: F401 (fixtures)
    KEYS,
    _inline,
    engine,
    gateway,
    house,
    models,
)
from tests.test_live_start_postgres import (  # noqa: F401 (fixtures)
    VOICE,
    db,
    desk,
    pg,
)
from voice_gateway import server
from voice_gateway.engines import cascade

GPT = "gpt-live-1"
#: How each of the two speaks; stand nowhere else.
FIRST = "Speak like a lighthouse keeper 2V7."
SECOND = "Speak like a train conductor 6L3."


@pytest_asyncio.fixture
async def spare(house, monkeypatch):  # noqa: F811
    """The house with the models of a second voice, which is the backup."""
    # The pipeline of two voices needs Pipecat; the first one asks its servers.
    monkeypatch.setattr(
        cascade.WithBackup, "__call__", lambda self: self.first(), raising=True
    )
    await house.rows("b-", keys={s: f"backup-{s}-mark-77e1" for s in KEYS})

    async def voice(prefix: str, prompt: str, **over) -> str:
        row = await house.stored(
            config={
                "driver": "live",
                "live": {"engine": engine(prefix), "prompt": prompt},
            },
            is_global=True,
            **over,
        )
        return str(row["id"])

    async def choose(**value) -> None:
        kind = "live_voice_fallback"
        if "expert" in value:
            await house.db.set_default_voice(kind, value["expert"])
        else:
            await house.db.set_default_llm_model(kind, value["model"])

    async def off(model: str) -> None:
        row = await house.db.find_model_by_model_id(model)
        await house.db.update_model(str(row["id"]), enabled=False)

    async def job(job_id: str) -> SimpleNamespace:
        """How a talk ended up: its job and its session, as they are read."""
        row = await house.db.get_job(job_id)
        context = row["context"]
        context = json.loads(context) if isinstance(context, str) else context
        answer = await house.desk.client.get(
            f"/api/jobs/{job_id}/live-sessions", headers=house.owner
        )
        [view] = answer.json()["sessions"]
        return SimpleNamespace(
            id=job_id,
            status=row["status"],
            error=row["error_message"] or view["error"],
            notes=context["live_session"].get("notes") or [],
            session=view,
        )

    async def full(prefix: str = "") -> None:
        """The talking model of a voice is taken by a talk that runs."""
        await house.rows(
            prefix,
            **({"keys": {s: f"backup-{s}-mark-77e1" for s in KEYS}} if prefix else {}),
            llm={"params_json": {"live_voice": {"max_talks": 1}}},
        )
        blocks = await house.ask(voice=_inline(engine(prefix)))
        assert blocks.json()["live_session"]["status"] == "active", blocks.text

    first = await voice("", FIRST, display_name="Night desk")
    second = await voice("b-", SECOND, display_name="Spare desk")
    yield SimpleNamespace(
        house=house,
        desk=house.desk,
        first=first,
        second=second,
        voice=voice,
        choose=choose,
        off=off,
        full=full,
        job=job,
    )
    for kind in DEFAULT_KINDS:
        await house.db.set_default_llm_model(kind, None)


#: How the voice of the talk fails before the greeting, with what is told.
BROKEN = {
    "it is off": "'gemma-4-12b-it' is switched off",
    "its server is full": "every line of it is taken",
}


class TestBeforeTheGreeting:
    async def _break(self, spare, how: str) -> None:
        if how == "it is off":
            await spare.off("gemma-4-12b-it")
        else:
            await spare.full()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("way", ["phone", "page"])
    @pytest.mark.parametrize("how", BROKEN)
    @pytest.mark.parametrize("backup", ["own", "installed"])
    async def test_the_backup_has_the_talk(self, spare, how, backup, way):
        automation = await spare.house.automation(spare.first)
        await spare.choose(
            **({"expert": spare.second} if backup == "own" else {"model": VOICE})
        )
        await self._break(spare, how)
        if way == "phone":
            talk = await spare.job(await spare.house.ring(automation))
        else:
            started = await spare.desk.start(automation)
            assert started.status_code == 201, started.text
            talk = await spare.job(started.json()["job_id"])
        assert talk.status != "failed", talk.error
        assert talk.session["status"] == "active" and talk.session["error"] is None
        name = "Spare desk" if backup == "own" else "Front desk voice"
        assert talk.session["voice"]["name"] == name
        told = talk.session["backup"]
        assert (told["since"], told["stage"]) == (None, None)
        assert BROKEN[how] in told["reason"] and "Night desk" in told["reason"]
        assert told["voice"] == talk.session["voice"]
        [note] = talk.notes
        assert note.startswith(f"The backup voice '{name}' spoke from the start")
        assert BROKEN[how] in note
        # Its own way of speaking, and the job's texts.
        text = spare.desk.pod.handoffs[-1]["accept"]["instructions"]
        assert FIRST not in text and (SECOND in text) is (backup == "own")
        assert "## Facts" in text or "receptionist" in text.lower()
        assert spare.desk.pod.rejects == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize("way", ["phone", "page"])
    @pytest.mark.parametrize("how", BROKEN)
    @pytest.mark.parametrize("backup", ["missing", "off", "full", "the same"])
    async def test_nobody_is_left_to_speak(self, spare, how, backup, way):
        automation = await spare.house.automation(spare.first)
        await self._break(spare, how)
        if backup == "off":
            await spare.off("b-gemma-4-12b-it")
        elif backup == "full":
            await spare.full("b-")
        if backup == "the same":
            await spare.choose(expert=await spare.voice("", SECOND))
        elif backup != "missing":
            await spare.choose(expert=spare.second)
        before = await spare.desk.made()
        if way == "page":
            page = await spare.desk.start(automation)
            detail = page.json()["detail"]
            told = detail["message"]
            # Taken is what a visitor may wait for; the rest is to repair.
            busy = how == "its server is full"
            assert (detail["code"] == "busy") is busy, page.text
        else:
            told = (talk := await spare.job(await spare.house.ring(automation))).error
            assert talk.session["status"] == "failed"
            assert talk.session["backup"] is None
            # The caller is not left on an open line.
            assert len(spare.desk.pod.rejects) == 1
        # What is to repair comes first, and then why nobody helped.
        assert BROKEN[how] in told, told
        after = {
            "missing": None,
            "off": "The backup voice cannot step in: ",
            "full": "The backup voice failed too: ",
            "the same": "The backup voice cannot step in: ",
        }[backup]
        if after is None:
            assert "backup" not in told
        elif way == "phone":
            assert told.index(BROKEN[how]) < told.index(after)
        running = [
            s for s in spare.house.gateway.real.sessions.values() if s.state == "active"
        ]
        others = (how == "its server is full") + (backup == "full")
        assert len(running) == others
        if how == "it is off" and way == "page" and backup != "full":
            assert (await spare.desk.made()).jobs == before.jobs

    @pytest.mark.asyncio
    async def test_a_request_that_names_a_broken_voice_is_still_refused(self, spare):
        """Somebody reads the answer: the voice was named just now."""
        await spare.choose(expert=spare.second)
        await spare.off("gemma-4-12b-it")
        refused = await spare.house.ask(voice=spare.first)
        assert refused.status_code == 422
        assert BROKEN["it is off"] in refused.json()["detail"]["message"]

    @pytest.mark.asyncio
    async def test_the_next_talk_begins_with_its_own_voice_again(self, spare):
        automation = await spare.house.automation(spare.first)
        await spare.choose(expert=spare.second)
        await spare.off("gemma-4-12b-it")
        first = await spare.job(await spare.house.ring(automation))
        await spare.house.rows()
        second = await spare.job(await spare.house.ring(automation))
        assert first.session["voice"]["name"] == "Spare desk"
        assert second.session["voice"]["name"] == "Night desk"
        assert (second.session["backup"], second.notes) == (None, [])


class TestBothGoToTheGateway:
    @pytest.mark.asyncio
    async def test_each_with_its_own_prompt_and_keys(self, spare):
        await spare.choose(expert=spare.second)
        talk = await spare.house.ask(voice=spare.first)
        assert talk.json()["live_session"]["status"] == "active", talk.text
        [push] = spare.house.pushes()
        [handoff] = spare.desk.pod.handoffs
        assert push["model"] == handoff["model"] != push["backup"]["model"]
        assert push["llm"]["api_key"] == KEYS["llm"]
        assert push["backup"]["llm"]["api_key"] == "backup-llm-mark-77e1"
        assert push["backup"]["llm"]["model"] == "b-gemma-4-12b-it"
        used, backup = (
            handoff["accept"]["instructions"],
            push["backup"]["instructions"],
        )
        cut = "\n## Date and time"
        assert (
            used.partition(cut)[0].replace(FIRST, SECOND) == (backup.partition(cut)[0])
        )
        assert FIRST in used and cut in backup
        # Nothing of the backup is a secret of the pod's.
        assert "backup" not in handoff and "77e1" not in json.dumps(handoff)
        view = (await spare.job(talk.json()["id"])).session
        assert view["backup"] is None and "spare_voice" not in view

    @pytest.mark.asyncio
    async def test_an_installed_one_stands_behind_it_by_name(self, spare):
        await spare.choose(model=VOICE)
        await spare.house.ask(voice=spare.first)
        push = spare.house.pushes()[0]
        assert push["backup"].keys() == {"model", "voice", "instructions"}
        assert push["backup"]["model"] == VOICE

    @pytest.mark.asyncio
    async def test_a_gateway_from_before_takes_the_first_alone(
        self, spare, monkeypatch
    ):
        """One that takes a voice of three models, and no second one."""
        await spare.choose(expert=spare.second)
        monkeypatch.setattr(server, "PIPELINE_VERSION", 1)
        talk = await spare.house.ask(voice=spare.first)
        assert talk.json()["live_session"]["status"] == "active", talk.text
        [push] = spare.house.pushes()
        assert "backup" not in push

    @pytest.mark.asyncio
    async def test_a_backup_without_a_place_does_not_hold_up_the_talk(self, spare):
        await spare.full("b-")
        await spare.choose(expert=spare.second)
        before = len(spare.house.pushes())
        talk = await spare.house.ask(voice=spare.first)
        assert talk.json()["live_session"]["status"] == "active", talk.text
        with_it, without = spare.house.pushes()[before:]
        assert "backup" in with_it and "backup" not in without

    @pytest.mark.asyncio
    async def test_none_is_set_and_nothing_more_is_asked(self, spare):
        talk = await spare.house.ask()
        assert talk.json()["live_session"]["status"] == "active"
        assert {note.path.rsplit("/", 1)[1] for note in spare.house.gateway.asked} == {
            "accept"
        }
        assert "backup" not in spare.desk.pod.handoffs[-1]


async def _reports(spare, session: dict, *events: dict) -> None:
    """The line's pod writes what the gateway said into the journal."""
    pod = LivePod(
        identity_id=str(uuid4()),
        connector_id=str(session["connector_id"]),
        driver="srw.gpt-live-sip",
    )
    outcome = await LiveExchange(db=spare.house.db).events(
        pod, str(session["id"]), EventsBody(events=list(events))
    )
    assert outcome.status == 200


def _switched(stage: str = "llm", why: str = "talking model: 401") -> dict:
    return {
        "event_id": f"evt_{uuid4().hex}",
        "kind": "error",
        "text": f"{why}; own:spare-desk goes on for own:night-desk",
        "payload": {"code": "voice_switched", "param": stage, "type": "voice_error"},
    }


class TestInTheTalk:
    @pytest.mark.asyncio
    async def test_the_job_and_the_card_say_since_when_and_why(
        self, spare, monkeypatch
    ):
        monkeypatch.setenv("LIVE_TIMEZONE", "Europe/Berlin")
        await spare.choose(expert=spare.second)
        talk = (await spare.house.ask(voice=spare.first)).json()["id"]
        row = await spare.house.session_of(talk)
        event = _switched()
        await _reports(spare, row, {"kind": "transcript", "text": "Hello"}, event)
        await _reports(spare, row, event)  # the driver sends a write again
        shown = await spare.job(talk)
        assert shown.session["status"] == "active" and shown.status != "failed"
        # It began with the first voice, and its cost stays there.
        assert shown.session["voice"]["name"] == "Night desk"
        told = shown.session["backup"]
        assert (told["stage"], told["reason"]) == ("llm", "talking model: 401")
        assert told["voice"]["name"] == "Spare desk"
        assert told["voice"]["models"][1] == "b-gemma-4-12b-it"
        [note] = shown.notes
        start, _, rest = note.partition(", because")
        assert start.startswith("The backup voice 'Spare desk' spoke from ")
        assert len(start.rsplit(" ", 1)[1]) == len("14:03")
        assert rest == " the first one failed: talking model: 401."

    @pytest.mark.asyncio
    async def test_other_errors_say_nothing_of_a_backup(self, spare):
        await spare.choose(expert=spare.second)
        talk = (await spare.house.ask(voice=spare.first)).json()["id"]
        row = await spare.house.session_of(talk)
        failed = _switched()
        failed["payload"]["code"] = "voice_failed"
        await _reports(spare, row, failed)
        shown = await spare.job(talk)
        assert (shown.session["backup"], shown.notes) == (None, [])

    @pytest.mark.asyncio
    async def test_admin_defaults_counts_the_talks_it_helped(self, spare):
        admin = await spare.desk.token(await spare.desk.person(admin=True), "admin")

        async def helped() -> int:
            answer = await spare.desk.client.get(
                "/api/admin/providers/defaults/live-voices", headers=admin
            )
            return answer.json()["backup_helped_7_days"]

        before = await helped()
        automation = await spare.house.automation(spare.first)
        await spare.choose(expert=spare.second)
        talk = await spare.house.ring(automation)
        assert await helped() == before
        row = await spare.house.session_of(talk)
        await _reports(spare, row, _switched(), _switched("tts", "speaking: 500"))
        assert await helped() == before + 1
        await spare.off("gemma-4-12b-it")
        await spare.house.ring(automation)
        assert await helped() == before + 2
        await spare.house.db.execute(
            "UPDATE live_sessions SET created_at = now() - interval '8 days' "
            "WHERE id = $1",
            row["id"],
        )
        assert await helped() == before + 1


class TestALineAtOpenai:
    @pytest_asyncio.fixture
    async def phone(self, spare):
        await spare.house.db.create_model(
            provider_kind="system",
            provider_ref="openai",
            model_id=GPT,
            display_label=GPT,
            capabilities=["live_voice"],
            family="default",
            params_json=None,
            enabled=True,
        )
        line = await spare.desk.line(GPT)
        yield await spare.desk.new_automation(line)
        row = await spare.house.db.find_model_by_model_id(GPT)
        await spare.house.db.delete_model(str(row["id"]))

    async def _gpt(self, spare, voice: str) -> str:
        row = await spare.house.stored(
            config={
                "driver": "live",
                "live": {"engine": {"model": GPT, "voice": voice}, "prompt": SECOND},
            },
            is_global=True,
            display_name="Spare GPT",
        )
        return str(row["id"])

    @pytest.mark.asyncio
    async def test_the_driver_has_another_voice_for_a_refused_call(self, spare, phone):
        await spare.choose(expert=await self._gpt(spare, "cedar"))
        spare.desk.pod.refusals = {"marin": (400, "voice_not_available")}
        with pytest.MonkeyPatch.context() as patch:
            # The engine takes the second: this gateway knows no GPT-Live.
            decide = spare.desk.pod._decide

            async def takes(session, action, body):
                return (
                    None if action == "accept" else await decide(session, action, body)
                )

            patch.setattr(spare.desk.pod, "_decide", takes)
            talk = await spare.job(await spare.house.ring(phone))
        [handoff] = spare.desk.pod.handoffs
        assert handoff["backup"]["accept"]["voice"] == "cedar"
        assert SECOND in handoff["backup"]["accept"]["instructions"]
        assert SECOND not in handoff["accept"]["instructions"]
        assert talk.session["status"] == "active"
        assert talk.session["voice"]["name"] == "Spare GPT"
        assert "HTTP 400 voice_not_available" in talk.session["backup"]["reason"]
        assert "spoke from the start" in talk.notes[0]

    @pytest.mark.asyncio
    async def test_both_refused(self, spare, phone):
        await spare.choose(expert=await self._gpt(spare, "cedar"))
        spare.desk.pod.refusals = {
            "marin": (401, "invalid_api_key"),
            "cedar": (429, "insufficient_quota"),
        }
        talk = await spare.job(await spare.house.ring(phone))
        assert talk.session["status"] == "failed" and talk.session["backup"] is None
        first, _, second = talk.error.partition("The backup voice failed too")
        assert "401" in first and "insufficient_quota" in second

    @pytest.mark.asyncio
    async def test_a_voice_of_the_gateway_cannot_help_there(self, spare, phone):
        """The driver has the key of one engine only."""
        await spare.choose(expert=spare.second)
        spare.desk.pod.refusals = {"marin": (401, "invalid_api_key")}
        talk = await spare.job(await spare.house.ring(phone))
        assert "backup" not in spare.desk.pod.handoffs[-1]
        assert talk.session["status"] == "failed"
        assert "The backup voice cannot step in: This line runs at OpenAI" in talk.error
        assert talk.error.index("HTTP 401 invalid_api_key") < talk.error.index("The b")


class TestAPageAtOpenai:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("backup", [True, False])
    async def test_a_talk_the_engine_did_not_make_is_made_again(
        self,
        direct,  # noqa: F811
        backup,
    ):
        direct.engine.unknown_voices = {"marin"}
        if backup:
            row = await direct.db.create_expert(
                name=f"voice-{uuid4().hex}",
                display_name="Spare GPT",
                expert_type="worker",
                owner_id=direct.owner,
                is_global=True,
                config={
                    "driver": "live",
                    "live": {
                        "engine": {"model": MODEL, "voice": "cedar"},
                        "prompt": SECOND,
                    },
                },
            )
            await direct.db.set_default_voice("live_voice_fallback", str(row["id"]))
        try:
            answer = await direct.start()
        finally:
            await direct.db.set_default_llm_model("live_voice_fallback", None)
        creates = [create["session"] for create in direct.engine.page_creates]
        if not backup:
            assert answer.status_code == 502, answer.text
            assert len(creates) == 1
            return
        assert answer.status_code == 201, answer.text
        assert [c["audio"]["output"]["voice"] for c in creates] == ["marin", "cedar"]
        assert SECOND in creates[1]["instructions"]
        session = await direct.store.get(answer.json()["session_id"])
        assert session["status"] == "active"
        assert session["metadata"]["voice"]["name"] == "Spare GPT"
        assert session["metadata"]["backup"]["since"] is None

    @pytest.mark.asyncio
    async def test_a_voice_of_three_models_has_it_on_another_line(
        self,
        spare,
        direct,  # noqa: F811
    ):
        """More of it is in ``test_live_other_line_postgres.py``; here the voice is
        put together, and the gateway gets its three models."""
        await spare.choose(expert=spare.second)
        direct.app.state.resources.settings.live_audio_socket_enabled = True
        direct.engine.create_refusal = (429, "insufficient_quota", "no")
        answer = await direct.start()
        assert answer.status_code == 201, answer.text
        assert answer.json()["transport"]["type"] == "websocket"
        talk = await spare.job(answer.json()["job_id"])
        assert talk.session["voice"]["name"] == "Spare desk"
        assert "insufficient_quota" in talk.session["backup"]["reason"]
        [push] = spare.house.pushes()
        assert push["llm"]["model"] == "b-gemma-4-12b-it" and "backup" not in push
        [handoff] = direct.pod.handoffs
        assert SECOND in handoff["accept"]["instructions"]
        session = await direct.store.get(answer.json()["session_id"])
        assert str(session["connector_id"]) == spare.desk.connector
