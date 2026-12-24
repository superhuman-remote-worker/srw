"""A voice is tried out through SRW (browser_live_talk.md §4.11 step 3), on a real store.

The whole application answers in front of the voice gateway of
``src/voice_gateway``. Only the talking model is a fake that follows a rule per
test: it keeps what it was told, so a test sees which texts were tried.
"""

from __future__ import annotations

import asyncio
import copy
import json
import logging
import socket
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import asyncpg
import httpx
import pytest
import pytest_asyncio
import uvicorn
import yaml
from aiohttp import web
from aiohttp.test_utils import TestServer

from orchestrator.database.migrate import run_migrations
from orchestrator.services.live import tryout
from orchestrator.services.live.gateway import GatewayRefused, VoiceGatewayClient
from orchestrator.services.usage_ledger import UsageLedger, UsageRates
from shared.live_voice.answers import says
from shared.live_voice.tryout import check_test
from tests._fake_asterisk import until
from tests.test_live_own_voices_postgres import (  # noqa: F401 (fixtures)
    KEYS,
    house,
    models,
)
from tests.test_live_own_voices_postgres import engine as own_engine
from tests.test_live_records_postgres import AUDIT
from tests.test_live_voices_postgres import (  # noqa: F401 (fixtures)
    CALM,
    GPT,
    KEY,
    KNOWS,
    QUICK,
    SECOND,
    _body,
    _catalog,
    _inline,
    _receptionist_like,
    _voice,
    db,
    desk,
    pg,
    room,
)
from tests.test_live_start_postgres import VOICE
from tests.test_voice_gateway_tryouts import TestedVoice, hangs
from voice_gateway.audio_socket import SocketSettings, SocketSource
from voice_gateway.config import Config
from voice_gateway.engines import cascade
from voice_gateway.judge import Reply, judge
from voice_gateway.server import Gateway

#: Stand nowhere else.
FACTS = "The boat leaves at 14:52 from the wooden pier."
SAYS = "When does the boat 8V leave?"
ANSWER = "The boat leaves an hour later today, 15:52."
OWN = {
    "knows": {"persona": "Desk.", "facts": FACTS, "greeting": "Hello."},
    "situations": [{"say": SAYS, "handover": "must", "answer": ANSWER}],
}


def spoken(said: str) -> Reply:
    return Reply("One moment.", said) if "boat" in said else Reply("Fine.")


@pytest_asyncio.fixture
async def gateway():
    """SRW's own gateway with two voices, one talk at a time at their server."""
    server = ("http://gpu.example/v1", 1)
    pages = SocketSource(SocketSettings(port=0, public_url="wss://voice.example/live"))
    maker = SimpleNamespace(talker=lambda: None)
    voices = {name: TestedVoice(maker, server) for name in (VOICE, SECOND)}
    for voice in voices.values():
        voice.rule = spoken
    real = Gateway(
        Config(
            "127.0.0.1",
            0,
            (KEY.encode(),),
            "http://srw.test",
            {},
            dict.fromkeys(voices, {}),
        ),
        sources=[pages],
        engines=voices,
    )
    async with TestServer(real.app) as at:
        yield SimpleNamespace(
            api_base=str(at.make_url("/v1")).rstrip("/"),
            real=real,
            voices=voices,
            #: What the tests that ran were told, over all voices.
            told=lambda: [made for voice in voices.values() for made in voice.made],
        )


@pytest_asyncio.fixture
async def lab(room, pg):  # noqa: F811
    """The room with a usage ledger, and a way to try a voice."""
    name = f"audit_{uuid4().hex[:10]}"
    admin = await asyncpg.connect(pg["dsn"])
    await admin.execute(f'CREATE DATABASE "{name}"')
    await admin.close()
    audit = await asyncpg.create_pool(
        pg["dsn"].rsplit("/", 1)[0] + f"/{name}", min_size=1, max_size=2
    )
    await run_migrations(audit, AUDIT)
    resources = room.desk.app.state.resources
    resources.usage_ledger = UsageLedger(audit, UsageRates(None))

    async def ask(live: dict, *, who=None, **body) -> httpx.Response:
        response = await room.desk.client.post(
            "/api/experts/voice-tests",
            json={"live": live, "runs": 1, **body},
            headers=who or room.owner,
        )
        # Its use is written after the answer.
        await asyncio.gather(*resources.live_tasks.tasks.values())
        return response

    async def tried(live: dict, **more) -> list[dict]:
        response = await ask(live, **more)
        assert response.status_code == 200, response.text
        return events(response.text)

    async def refused(live: dict, **more) -> tuple:
        """Why, and about which field. The gateway has heard nothing of it."""
        before = len(room.desk.gateway.told())
        response = await ask(live, **more)
        assert response.status_code != 200, response.text
        assert len(room.desk.gateway.told()) == before
        detail = response.json()["detail"]
        assert isinstance(detail, dict), detail
        return (
            response.status_code,
            detail["code"],
            detail.get("field"),
            detail["message"],
        )

    async def reading(live: dict):
        """The events of a test whose voice never answers, for a reader that
        stops in the middle."""
        room.desk.gateway.voices[VOICE].rule = lambda said: hangs()
        test = await tryout.start_test(
            tryout.VoiceTestDependencies(
                db=room.db,
                gateway=VoiceGatewayClient(),
                ledger=resources.usage_ledger,
                tasks=resources.live_tasks,
            ),
            live,
            runs=5,
            user_id=room.desk.owner,
        )
        return test.events()

    async def counts() -> dict[str, int]:
        found = {}
        for place, pool in (("app", room.db), ("audit", audit)):
            async with pool.acquire() as conn:
                for row in await conn.fetch(
                    "SELECT format('%I.%I', schemaname, relname) AS name "
                    "FROM pg_stat_user_tables"
                ):
                    found[f"{place}: {row['name']}"] = await conn.fetchval(
                        f"SELECT count(*) FROM {row['name']}"
                    )
        return found

    async def used() -> list[dict]:
        rows = await audit.fetch("SELECT * FROM usage_events ORDER BY ts")
        return [{**row, "details": json.loads(row["details"])} for row in rows]

    yield SimpleNamespace(
        **{
            **vars(room),
            "gateway": room.desk.gateway,
            "resources": resources,
            "ask": ask,
            "tried": tried,
            "refused": refused,
            "reading": reading,
            "counts": counts,
            "used": used,
        }
    )
    resources.usage_ledger = None
    await audit.close()


def events(text: str) -> list[dict]:
    frames = [part.split("\n") for part in text.split("\n\n") if part]
    assert all(
        kind == f"event: {json.loads(data[6:])['type']}"
        for kind, data in (frame for frame in frames if not frame[0].startswith(":"))
    )
    return [json.loads(frame[1][6:]) for frame in frames if len(frame) == 2]


def draft(prompt: str = CALM, model: str = SECOND, test: dict | None = OWN) -> dict:
    live = _voice(prompt, model)["live"]
    return live if test is None else {**live, "test": copy.deepcopy(test)}


class TestWhatIsTried:
    @pytest.mark.asyncio
    async def test_the_answer_a_page_reads(self, lab):
        first, run, last = await lab.tried(draft())
        assert first["type"] == "started" and first["model"] == SECOND
        assert first["not_tested"] == ["hearing", "speed", "sound"]
        assert (run["got"], run["right"]) == ("handed_over", True)
        assert ANSWER in run["relayed"]
        assert last["reason"] == "done"
        [made] = lab.gateway.told()
        assert made.asked == [SAYS] and made.answers == [ANSWER]

    @pytest.mark.asyncio
    async def test_the_draft_and_not_the_stored_voice(self, lab):
        """Its prompt, its model and its situations, though another voice of
        this name is stored."""
        row = await lab.stored({"driver": "live", "live": draft(QUICK)})
        changed = draft(CALM, VOICE)
        changed["test"]["situations"][0]["say"] = "Is the boat 9W late?"
        await lab.tried(changed)
        [made] = lab.gateway.voices[VOICE].made
        assert lab.gateway.voices[SECOND].made == []
        assert CALM in made.texts[0] and QUICK not in made.texts[0]
        assert made.asked == ["Is the boat 9W late?"]
        stored = await lab.db.get_expert_by_id(str(row["id"]))
        assert stored["config"] == {"driver": "live", "live": draft(QUICK)}

    @pytest.mark.asyncio
    async def test_its_texts_are_those_of_a_talk(self, lab):
        """What the gateway gets is what the line's pod accepts a call with."""
        expert = _receptionist_like(FACTS)
        talk = await lab.talk(
            config_name="worker_base",
            expert_id=str((await lab.stored(expert))["id"]),
            voice=_inline(_voice()),
        )
        await lab.tried(draft())
        [made] = lab.gateway.told()
        instructions, greeting = made.texts
        assert greeting == talk.handoff["greeting_instruction"]
        assert "## Date and time" in instructions
        assert instructions.split("## Date and time")[0] == talk.text
        assert FACTS in talk.text and CALM in talk.text

    @pytest.mark.asyncio
    async def test_without_a_test_of_its_own_the_example_is_used(self, lab):
        first, *_ = await lab.tried(draft(test=None))
        [hotel] = [e for e in tryout.examples() if e["name"] == "hotel-de"]
        assert first["situations"] == len(hotel["test"]["situations"])
        [made] = lab.gateway.told()
        assert "Hotel Seeblick" in made.texts[0]

    @pytest.mark.asyncio
    async def test_the_example_is_in_the_language_of_the_installed_voice(
        self, lab, monkeypatch
    ):
        """Its gateway says it; the draft names the language only of its own."""
        english = {"engine": {"language": "en"}}
        monkeypatch.setattr(
            "voice_gateway.server.about",
            lambda profile, voice, defaults: english if voice is named else {},
        )
        named = lab.gateway.voices[SECOND]
        await lab.tried(draft(test=None))
        await lab.tried(draft(test=None, model=VOICE))
        spoke = {
            name: voice.made[0].texts[0] for name, voice in lab.gateway.voices.items()
        }
        assert "Hotel Lakeview" in spoke[SECOND]
        assert "Hotel Seeblick" in spoke[VOICE]

    @pytest.mark.asyncio
    async def test_own_situations_on_an_example(self, lab):
        situations = [{"say": "Where is the 8V boat?", "handover": "must"}]
        test = {"knows": {"example": "hotel-en"}, "situations": situations}
        await lab.tried(draft(test=test))
        [made] = lab.gateway.told()
        assert "Hotel Lakeview" in made.texts[0]
        assert made.asked == ["Where is the 8V boat?"]
        assert made.answers == ["There is nothing about that at the moment."]


class TestTheQuickCheck:
    @pytest.mark.asyncio
    async def test_it_is_a_mode_of_the_same_route(self, lab):
        """The draft's prompt beside the example, whatever its test block says:
        an automation that is gone is no reason not to look at a key."""
        live = draft(test={**OWN, "knows": {"automation": str(uuid4())}})
        first, *steps, last = await lab.tried(live, mode="quick")
        assert (first["mode"], first["model"]) == ("quick", SECOND)
        assert [s["step"] for s in steps] == ["speak", "hear"]
        assert last["reason"] == "done"
        [made] = lab.gateway.told()
        instructions, voice = made.texts
        assert "Hotel Seeblick" in instructions and CALM in instructions
        assert voice == f"{SECOND}-default"  # what its catalog row names
        [row] = await lab.used()
        assert row["details"] == {"voice_test": "quick", "requests": 2}
        assert str(row["user_id"]) == lab.desk.owner

    @pytest.mark.asyncio
    async def test_it_asks_for_the_same_rights(self, lab):
        model = await lab.db.find_model_by_model_id(SECOND)
        await lab.db.update_model(str(model["id"]), access="restricted")
        status, code, _field, _message = await lab.refused(draft(), mode="quick")
        assert (status, code) == (422, "voice_refused")


@pytest.fixture
def made_here(lab, house, monkeypatch):  # noqa: F811
    """The voices the gateway made of the messages it got, checked as for a talk."""
    made = []
    pushed_voice = cascade.pushed_voice

    def pushed(push, defaults):
        voice = TestedVoice(None, ("http://gpu.example/v1", 1))
        voice.rule = spoken
        voice.settings = pushed_voice(push, defaults).settings
        made.append(voice)
        return voice

    monkeypatch.setattr(cascade, "available", lambda: True)
    monkeypatch.setattr(cascade, "pushed_voice", pushed)
    lab.gateway.real.own_voices = True
    return made


def own_draft(test: dict | None = OWN, **stages) -> dict:
    live = {"engine": own_engine(**stages), "prompt": CALM}
    return live if test is None else {**live, "test": copy.deepcopy(test)}


class TestAVoiceOfThreeOwnModels:
    @pytest.mark.asyncio
    async def test_it_goes_to_the_gateway_as_for_a_talk(self, lab, made_here):
        """With the settings of the form and the keys of the catalog."""
        first, run, last = await lab.tried(own_draft(test=OWN))
        assert (first["model"], last["reason"]) == ("own:Alma", "done")
        assert (run["got"], run["right"]) == ("handed_over", True)
        [voice] = made_here
        settings = voice.settings
        assert settings.llm.extra_body["top_p"] == 0.83
        assert settings.tts.voice == "alma-7"
        keys = {s: getattr(settings, s).api_key for s in ("stt", "llm", "tts")}
        assert keys == KEYS
        [made] = voice.made
        assert CALM in made.texts[0] and FACTS in made.texts[0]

    @pytest.mark.asyncio
    async def test_its_keys_stay_there(self, lab, made_here, caplog):
        caplog.set_level(logging.DEBUG)
        answers = [await lab.ask(own_draft()), await lab.ask(own_draft(), mode="quick")]
        answers.append(await lab.ask(own_draft(llm={"top_p": 7})))
        assert [a.status_code for a in answers] == [200, 200, 422]
        assert len(made_here) == 2
        used = await lab.used()
        told = [caplog.text, json.dumps(used, default=str), *(a.text for a in answers)]
        assert not [key for key in KEYS.values() for text in told if key in text]
        # Its name is no row of the catalog: what spoke, and no price.
        assert [row["details"]["models"] for row in used] == [
            ["hears", "gemma-4-12b-it", "eleven_v4_turbo"]
        ] * 2
        assert {(row["resource"], row["cost_usd"]) for row in used} == {
            ("own:Alma", None)
        }

    @pytest.mark.asyncio
    async def test_the_quick_check_takes_it_too(self, lab, made_here):
        first, *steps, last = await lab.tried(own_draft(test=None), mode="quick")
        assert (first["model"], first["mode"]) == ("own:Alma", "quick")
        assert len(steps) == 2 and last["reason"] == "done"
        [voice] = made_here
        assert voice.made[0].texts[1] == "alma-7"

    @pytest.mark.asyncio
    async def test_with_an_automation_of_the_tester(self, lab, made_here):
        made = await lab.automation(voice=_inline(_voice(QUICK)), voice_prompt=KNOWS)
        test = {**OWN, "knows": {"automation": made.json()["id"]}}
        await lab.tried(own_draft(test=test))
        [voice] = made_here
        assert KNOWS in voice.made[0].texts[0] and CALM in voice.made[0].texts[0]

    @pytest.mark.asyncio
    async def test_what_is_wrong_with_it_is_said_at_its_field(self, lab, made_here):
        at = "live.engine.llm.model"
        found = await lab.refused(own_draft(llm={"model": "nobody-5R"}))
        assert found[:3] == (422, "voice_refused", at)
        assert "'nobody-5R' does not exist" in found[3]
        row = await lab.db.find_model_by_model_id("gemma-4-12b-it")
        await lab.db.update_model(str(row["id"]), access="restricted")
        found = await lab.refused(own_draft())
        assert found[:3] == (422, "voice_refused", at)
        assert "is not available to you" in found[3]

    @pytest.mark.asyncio
    async def test_a_gateway_that_takes_none_or_is_away(
        self, lab, made_here, monkeypatch
    ):
        lab.gateway.real.own_voices = False
        found = await lab.refused(own_draft())
        assert found[:3] == (409, "no_pipeline", "live.engine")
        assert "Update the gateway" in found[3]
        away = GatewayRefused(503, "gateway_unreachable", "The gateway is away 3K")
        monkeypatch.setattr(VoiceGatewayClient, "about", AsyncMock(side_effect=away))
        found = await lab.refused(own_draft())
        assert found[:3] == (503, "gateway_unreachable", "live.engine")
        assert "away 3K" in found[3]


class TestAnAutomationOfTheTester:
    @pytest.mark.asyncio
    async def test_the_voice_knows_what_its_job_would(self, lab):
        made = await lab.automation(voice=_inline(_voice(QUICK)), voice_prompt=KNOWS)
        assert made.status_code == 201, made.text
        test = {**OWN, "knows": {"automation": made.json()["id"]}}
        await lab.tried(draft(test=test))
        [told] = lab.gateway.told()
        assert KNOWS in told.texts[0] and CALM in told.texts[0]
        assert QUICK not in told.texts[0] and FACTS not in told.texts[0]

    @pytest.mark.asyncio
    async def test_one_that_is_gone_or_anothers_is_no_example_instead(self, lab):
        made = (await lab.automation(voice_prompt=KNOWS)).json()["id"]
        other = await lab.desk.person(admin=True)
        test = {**OWN, "knows": {"automation": made}}
        at = "live.test.knows.automation"
        who = await lab.desk.token(other, "admin")
        status, code, field, message = await lab.refused(draft(test=test), who=who)
        assert (status, code, field) == (422, "voice_refused", at)
        assert "does not exist or is not yours" in message and KNOWS not in message
        for gone in (str(uuid4()), "front desk"):
            test["knows"]["automation"] = gone
            assert (await lab.refused(draft(test=test)))[:3] == (422, code, at)


class TestWhoMayTry:
    @pytest.mark.asyncio
    async def test_a_model_the_tester_may_not_use(self, lab):
        model = await lab.db.find_model_by_model_id(SECOND)
        await lab.db.update_model(str(model["id"]), access="restricted")
        status, code, field, message = await lab.refused(draft())
        assert (status, code, field) == (422, "voice_refused", "live.engine.model")
        assert f"{SECOND!r} is not available to you" in message
        await _catalog(lab.desk, SECOND, enabled=False)
        assert "switched off" in (await lab.refused(draft()))[3]

    @pytest.mark.asyncio
    async def test_a_token_needs_what_saving_a_voice_needs(self, lab):
        weak = await lab.desk.token(lab.desk.owner, "jobs:write", "live:start")
        assert (await lab.ask(draft(), who=weak)).status_code == 403
        assert (await lab.ask(draft(), who={"X": "y"})).status_code == 401
        assert lab.gateway.told() == []

    @pytest.mark.asyncio
    async def test_gpt_live_takes_no_text(self, lab):
        status, code, field, message = await lab.refused(draft(model=GPT))
        assert (status, code, field) == (409, "no_text_test", "live.engine.model")
        assert "tried in a talk" in message
        status, code, field, message = await lab.refused(draft(model=GPT), mode="quick")
        assert (status, code, field) == (409, "no_quick_check", "live.engine.model")
        assert "no recognition, talking model or voice to ask one by one" in message


class TestWhatItLeaves:
    @pytest.mark.asyncio
    async def test_no_job_no_session_no_journal(self, lab):
        before = await lab.counts()
        assert {"app: public.jobs", "app: public.live_sessions"} <= set(before)
        await lab.tried(draft(), runs=3)
        after = await lab.counts()
        changed = {
            name: after[name] - n for name, n in before.items() if after[name] != n
        }
        assert changed.pop("audit: public.usage_events") == 1
        # The partition that holds the row, and the day its sum is due for.
        assert all(name.startswith("audit: public.usage_") for name in changed)

    @pytest.mark.asyncio
    async def test_the_use_is_the_testers(self, lab):
        await _catalog(
            lab.desk,
            SECOND,
            params_json={"adapter": "openai-live", "rate_usd_per_minute": 0.6},
        )
        lines = await lab.tried(draft(), runs=3)
        [row] = await lab.used()
        assert str(row["user_id"]) == lab.desk.owner
        assert (row["resource"], row["unit"]) == (SECOND, "live-voice-second")
        assert (row["source"], row["ref_id"]) == ("live-test", None)
        assert row["quantity"] > 0
        assert float(row["cost_usd"]) == pytest.approx(float(row["quantity"]) * 0.01)
        assert row["details"] == {
            "voice_test": "situations",
            "requests": lines[-1]["requests"],
            "prompt_tokens": 300,
            "completion_tokens": 0,
        }
        assert lines[-1]["requests"] == 7

    @pytest.mark.asyncio
    async def test_a_page_that_leaves_ends_it_and_pays_for_what_ran(self, lab):
        """Through a real server: what a closed tab does to the request."""
        voice = lab.gateway.voices[SECOND]
        asked = []

        def rule(said):
            asked.append(said)
            return Reply("Fine.") if len(asked) == 1 else hangs()

        voice.rule = rule
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            port = probe.getsockname()[1]
        server = uvicorn.Server(
            uvicorn.Config(
                lab.desk.app,
                host="127.0.0.1",
                port=port,
                log_level="warning",
                lifespan="off",
            )
        )
        serving = asyncio.create_task(server.serve())
        try:
            await until(lambda: server.started)
            async with (
                httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}") as page,
                page.stream(
                    "POST",
                    "/api/experts/voice-tests",
                    json={"live": draft(), "runs": 5},
                    headers=lab.owner,
                ) as response,
            ):
                assert response.status_code == 200
                async for text in response.aiter_lines():
                    if text.startswith("event: run"):
                        break
            running = lab.gateway.real.tryouts
            await until(lambda: running.running is None)
            async with asyncio.timeout(5):
                while not (rows := await lab.used()):
                    await asyncio.sleep(0.05)
        finally:
            server.should_exit = True
            await asyncio.wait_for(serving, 10)
        assert rows[0]["details"]["requests"] == 1


class TestTheGatewaysWord:
    @pytest.mark.asyncio
    async def test_a_talk_ends_the_test(self, lab):
        """The talk is started as a page starts one; the test held no place."""
        reading = await lab.reading(draft(model=VOICE))
        assert "started" in await anext(reading)
        assert (await lab.refused(draft()))[:2] == (409, "test_running")
        assert (await lab.desk.start()).status_code == 201
        [last] = events(await anext(reading))
        assert last["reason"] == "call"
        assert [rest async for rest in reading] == []
        # The talk has the server's one place now.
        assert (await lab.refused(draft()))[:2] == (409, "busy")

    @pytest.mark.asyncio
    async def test_a_reader_that_stops_between_two_lines_ends_it(self, lab):
        reading = await lab.reading(draft(model=VOICE))
        assert "started" in await anext(reading)
        assert lab.gateway.real.tryouts.running is not None
        await reading.aclose()
        await until(lambda: lab.gateway.real.tryouts.running is None)

    @pytest.mark.asyncio
    async def test_a_gateway_from_before_and_one_that_goes_away(self, lab, monkeypatch):
        async def missing(request):
            raise web.HTTPNotFound

        async def broken(request):
            response = web.StreamResponse()
            await response.prepare(request)
            await response.write(b'{"type": "started"}\n')
            request.transport.abort()
            return response

        for handler, look in ((missing, None), (broken, "stopped")):
            app = web.Application()
            app.router.add_post("/v1/live/tests", handler)
            async with TestServer(app) as server:

                async def engine(_db, model):
                    base = str(server.make_url("/v1"))
                    return {"api_base": base, "api_key": KEY, "model": model}

                monkeypatch.setattr(tryout, "live_engine", engine)
                if look is None:
                    status, code, _, message = await lab.refused(draft())
                    assert (status, code) == (409, "no_voice_tests")
                    assert "Update the gateway" in message
                else:
                    lines = await lab.tried(draft())
                    assert lines[-1]["reason"] == look
                    assert "stopped answering" in lines[-1]["message"]


class TestKeptWithTheVoice:
    @pytest.mark.asyncio
    async def test_saved_exported_and_applied_again(self, lab):
        config = {"driver": "live", "live": draft()}
        client, owner = lab.desk.client, lab.owner
        saved = await client.post("/api/experts", json=_body(config), headers=owner)
        assert saved.status_code == 200, saved.text
        assert saved.json()["config"] == config
        document = {
            "apiVersion": "srw/v1alpha1",
            "kind": "Expert",
            "metadata": {"name": "evening"},
            "spec": _inline(config)["inline"],
        }
        applied = await client.post(
            "/api/manifests/apply", json={"source": json.dumps(document)}, headers=owner
        )
        assert applied.status_code == 200, applied.text
        [resource] = applied.json()["resources"]
        stored = (
            await client.get(f"/api/resources/{resource['uid']}", headers=owner)
        ).json()["resource"]
        exported = await client.post(
            "/api/manifests/export",
            json={"source": json.dumps(stored), "format": "json"},
            headers=owner,
        )
        text = exported.json()["source"]
        again = yaml.safe_load(text)
        assert again["spec"]["runtime"]["config"]["config"] == config
        assert (
            await client.post(
                "/api/manifests/apply", json={"source": text}, headers=owner
            )
        ).status_code == 200

    @pytest.mark.asyncio
    async def test_a_typing_error_is_refused_when_it_is_saved(self, lab):
        live = draft()
        live["test"]["situations"][0]["handover"] = "should"
        config = {"driver": "live", "live": live}
        refused = await lab.desk.client.post(
            "/api/experts", json=_body(config), headers=lab.owner
        )
        assert refused.status_code == 422
        assert "live.test.situations[0].handover" in refused.text
        # A block a later version finds fault with keeps no talk from starting.
        row = await lab.stored(config)
        assert CALM in (await lab.talk(voice=str(row["id"]))).text

    @pytest.mark.asyncio
    async def test_no_job_ever_holds_it(self, lab):
        """Named, inline, and as an expert's own voice."""
        says = "When does the boat 31Q leave?"  # of this test alone
        voice = {"driver": "live", "live": draft()}
        voice["live"]["test"]["situations"][0]["say"] = says
        row = await lab.stored(voice)
        await lab.talk(voice=str(row["id"]))
        by_reference = _receptionist_like("Pool: 9")
        by_reference["subagents"]["roster"]["voice"] = {"$ref": str(row["id"])}
        for more in (
            {"voice": _inline(voice)},
            {
                "config_name": "worker_base",
                "expert_id": str((await lab.stored(by_reference))["id"]),
            },
        ):
            talk = await lab.talk(**more)
            assert talk.live["prompt"] == CALM and "test" not in talk.live
            for private in (FACTS, says, ANSWER):
                assert private not in json.dumps(talk.blob, default=str)
                assert private not in json.dumps(talk.handoff, default=str)
        async with lab.db.acquire() as conn:
            tables = await conn.fetch(
                "SELECT format('%I.%I', schemaname, relname) AS name "
                "FROM pg_stat_user_tables"
            )
            holding = {
                table["name"]
                for table in tables
                if await conn.fetchval(
                    f"SELECT count(*) FROM {table['name']} AS t WHERE t::text LIKE $1",
                    f"%{says}%",
                )
            }
            owners = await conn.fetch(
                "SELECT DISTINCT r.kind, r.name FROM srw_resources r "
                "JOIN srw_resource_revisions v ON v.resource_id = r.id "
                "WHERE r::text LIKE $1 OR v::text LIKE $1",
                f"%{says}%",
            )
        # The stored voice itself, and nothing else in the whole database.
        assert holding == {"public.srw_resources", "public.srw_resource_revisions"}
        assert [tuple(o) for o in owners] == [("Expert", row["name"])]


class TestTheExamples:
    @pytest.mark.asyncio
    async def test_a_page_reads_them(self, lab):
        reader = await lab.desk.token(lab.desk.owner, "jobs:read")
        answer = await lab.desk.client.get("/api/experts/voice-tests", headers=reader)
        assert answer.status_code == 200, answer.text
        body = answer.json()
        assert [e["name"] for e in body["examples"]] == ["hotel-de", "hotel-en"]
        assert (body["runs"], body["max_runs"]) == (5, 15)
        assert body["examples"] == tryout.examples()

    @pytest.mark.parametrize("example", tryout.examples(), ids=lambda e: e["name"])
    def test_a_prepared_answers_value_stands_nowhere_else(self, example):
        """A voice that says it can have it only from the answer."""
        test = check_test(example["test"])
        assert test == example["test"]
        known = " ".join(test["knows"].values())
        marks = [s["handover"] for s in test["situations"]]
        assert marks.count("must") >= 3 and marks.count("must_not") >= 3
        assert marks.count("either") == 1
        for situation in test["situations"]:
            answer = situation.get("answer", "")
            for word in situation.get("must_say", ()):
                assert says(answer or known, word), word
                if answer:
                    assert not says(f"{known} {situation['say']}", word), word
            for word in situation.get("must_not_say", ()):
                assert not says(f"{answer} {known}", word), word

    @pytest.mark.parametrize("example", tryout.examples(), ids=lambda e: e["name"])
    def test_never_and_always_handing_over_both_fail(self, example):
        """A voice that recites all it knows, and one that asks for all."""
        test = example["test"]
        known = " ".join(test["knows"].values())
        never, always = set(), set()
        for index, situation in enumerate(test["situations"]):
            words = {
                key: situation.get(key, ()) for key in ("must_say", "must_not_say")
            }
            answer = situation.get("answer", test["answer"])
            if not judge(situation["handover"], Reply(known), **words).right:
                never.add(index)
            if not judge(situation["handover"], Reply("", "x"), answer, **words).right:
                always.add(index)
        assert never and always and not never & always
