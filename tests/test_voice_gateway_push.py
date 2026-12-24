"""A voice of its own for a ringing talk: the message, its answers, its places;
knowledge-base/knowledge/features/browser_live_talk.md §4.11 (WP8b).

What the gateway makes of the message for its three servers is here too, from
the settings alone. Talks with such a voice are in
``test_voice_gateway_pipeline.py``.
"""

from __future__ import annotations

import asyncio
import copy
import json
import logging
from pathlib import Path

import pytest
import pytest_asyncio

from shared.live_voice import MAX_PUSH_BYTES, check_push
from shared.live_voice.schema import SETTINGS, TALK
from tests.test_voice_gateway_audio_socket import SID, create
from tests.test_voice_gateway_channels import ACCEPT, Page
from voice_gateway.config import Config
from voice_gateway.engines import cascade
from voice_gateway.engines.cascade.formats import (
    chat_params,
    left_out,
    speech_request,
    transcription_request,
)
from voice_gateway.engines.cascade.settings import PipelineDefaults, pushed_settings
from voice_gateway.server import Gateway

DATA = Path(__file__).parent / "live_voice"
VOICES = json.loads((DATA / "voices.json").read_text())
#: What SRW makes of the rows of its catalog (tests/test_live_voice_models.py).
VOICES += [
    {**voice, "push": {"model": "own:front-desk", **voice["push"]}}
    for voice in json.loads((DATA / "catalog_voices.json").read_text())
]
NAMES = [voice["name"] for voice in VOICES]
#: A voice and its backup, each put together or installed.
PAIRS = json.loads((DATA / "two_voices.json").read_text())
#: The three stages of the voice whose talking model takes one talk.
PUSH = VOICES[0]["push"]
OWN = {"session": {**ACCEPT["session"], "model": "own:front-desk"}}
SENTENCE = "Zimmer 47 ist frei."
SID_2 = "live_" + "f" * 32


def changed(value: dict, change: dict) -> dict:
    value = copy.deepcopy(value)
    path, new = change.get("set") or (change["drop"], None)
    *parents, last = path.split(".")
    inner = value
    for name in parents:
        inner = inner.setdefault(name, {})
    if "set" in change:
        inner[last] = new
    else:
        del inner[last]
    return value


def path_of(request) -> str:
    url = request.url.partition("//")[2].partition("/")[2]
    query = "&".join(f"{k}={v}" for k, v in request.params.items())
    return f"/{url}" + (f"?{query}" if query else "")


# -- from the message to the requests ----------------------------------------------------


@pytest.mark.parametrize("voice", VOICES, ids=NAMES)
def test_the_message_becomes_the_requests_of_the_contract(voice):
    settings = pushed_settings(check_push(voice["push"]), PipelineDefaults())
    expected = voice["requests"]

    request = transcription_request(settings.stt, language=settings.language)
    assert path_of(request) == expected["stt"]["path"]
    assert sorted(request.form) == sorted(map(tuple, expected["stt"]["form"]))
    name, value = expected["stt"]["header"]
    assert request.headers == ({name: value} if value else {})

    params = chat_params(settings.llm, {"model": settings.llm.model})
    body = {**params, **params.pop("extra_body", {})}
    body.pop("extra_body", None)
    assert body == expected["llm"]["json"]
    assert settings.llm.base_url == voice["push"]["llm"]["base_url"]
    assert settings.llm.api_key == voice["push"]["llm"].get("api_key")

    request = speech_request(
        settings.tts,
        voice=settings.tts.voice,
        language=settings.language,
        text=SENTENCE,
    )
    assert path_of(request) == expected["tts"]["path"]
    asked = json.loads(json.dumps(expected["tts"]["json"]).replace("{text}", SENTENCE))
    assert request.json == asked
    name, value = expected["tts"]["header"]
    assert request.headers == ({name: value} if value else {})

    unsent = [f"stt.settings.{name}" for name in left_out(settings.stt)]
    unsent += [f"tts.settings.{name}" for name in left_out(settings.tts)]
    # Of the talking model SRW says it: the gateway gets finished fields.
    assert unsent == [at for at in voice["not_sent"] if not at.startswith("llm.")]


def test_the_talks_own_settings_arrive():
    push = {
        **PUSH,
        "turn": {"smart_turn": False, "speech_timeout_secs": 0.7},
        "barge_in": {"min_words": 4, "backchannels": ["Soso"]},
        "filler": "Kurz.",
        "hold_max": 0,
        "failed_talk": "",
    }
    defaults = PipelineDefaults("/models/vad.onnx", 340)
    settings = pushed_settings(check_push(push), defaults)
    assert (settings.name, settings.filler) == ("own:front-desk", "Kurz.")
    assert settings.turn.smart_turn is False
    assert settings.turn.speech_timeout_secs == 0.7
    assert settings.turn.vad_model_file == "/models/vad.onnx"
    assert settings.playout_lead_ms == 340
    assert settings.barge_in.min_words == 4
    assert settings.barge_in.backchannels == ("soso",)
    assert (settings.hold_max, settings.failed_talk) == (0, "")
    assert settings.failed_turn.startswith("Das habe ich gerade nicht")
    assert settings.llm.context_window == 12288
    # The two fields the gateway changes itself are not in the rest as well.
    assert (settings.llm.temperature, settings.llm.max_tokens) == (0.4, 280)
    assert settings.llm.extra_body == {"top_p": 0.9}


def _edges(schema: dict, edge: str):
    """The smallest or the largest value a schema lets through."""
    if "enum" in schema:
        return schema["enum"][0 if edge == "minimum" else -1]
    kind = schema["type"]
    if kind == "object":
        return {k: _edges(v, edge) for k, v in schema.get("properties", {}).items()}
    if kind == "boolean":
        return edge == "maximum"
    if kind == "array":
        length = 0 if edge == "minimum" else schema.get("maxItems", 3)
        return [_edges(schema["items"], edge)] * length
    if kind == "string":
        return "x" * schema.get("minLength" if edge == "minimum" else "maxLength", 0)
    return schema.get(edge, 1_000_000)


@pytest.mark.parametrize("edge", ["minimum", "maximum"])
@pytest.mark.parametrize("voice", VOICES, ids=NAMES)
def test_whatever_the_check_lets_through_the_gateway_can_use(voice, edge):
    push = {**voice["push"], **{name: _edges(v, edge) for name, v in TALK.items()}}
    for stage, formats in SETTINGS.items():
        push[stage] = {
            **push[stage],
            "settings": _edges(formats[push[stage]["api"]], edge),
        }
    settings = pushed_settings(check_push(push), PipelineDefaults())
    assert settings.hold_after_secs == push["hold_after_secs"]
    assert transcription_request(settings.stt, language="de").form
    voice_name, text = settings.tts.voice, SENTENCE
    assert speech_request(settings.tts, voice=voice_name, language="de", text=text).json


# -- the message over the API ----------------------------------------------------------------


@pytest_asyncio.fixture
async def page(monkeypatch):
    """A gateway that can run the cascade, with a talker for its engine."""
    monkeypatch.setattr(cascade, "preload", lambda: None)
    monkeypatch.setattr(cascade, "available", lambda: True)
    channel = Page()
    for voice in (cascade.CascadeFactory, cascade.WithBackup):
        monkeypatch.setattr(voice, "__call__", lambda self: channel.talker())
    await channel.open()
    channel.gateway.own_voices = True
    yield channel
    await channel.close()


async def push(page, session, body=None, **headers):
    response = await page.api.post(
        f"/v1/live/sessions/{getattr(session, 'id', session)}/pipeline",
        json=PUSH if body is None else body,
        headers=headers or None,
    )
    if response.status == 200:
        assert await response.read() == b""
        return 200, None
    error = (await response.json())["error"]
    return response.status, error["code"], error["message"], error.get("param")


@pytest.mark.asyncio
async def test_a_talk_gets_the_voice_pushed_while_it_rings(page):
    session = await page.ring()
    assert (await page.post(session, "accept", OWN)).status == 400  # not here yet
    assert await push(page, session) == (200, None)
    assert await push(page, session) == (200, None)
    assert (await page.post(session, "accept", OWN)).status == 200
    assert session.state == "active" and len(page.talkers) == 1
    # Another talk knows nothing of it, and no list shows it.
    other = await page.ring()
    response = await page.post(other, "accept", OWN)
    assert (await response.json())["error"]["code"] == "model_not_found"
    listed = await (await page.api.get("/v1/models")).json()
    assert listed["pipeline"] == 2
    assert [model["id"] for model in listed["data"]] == ["talker"]


@pytest.mark.asyncio
async def test_an_accept_may_still_name_an_installed_voice(page):
    session = await page.ring()
    assert await push(page, session) == (200, None)
    assert (await page.post(session, "accept", ACCEPT)).status == 200
    assert session.engine is page.talkers[0]
    assert set(session.places) == {"the gateway"}


@pytest.mark.asyncio
async def test_a_pushed_voice_goes_before_an_installed_one_of_its_name(
    page, monkeypatch
):
    made = []

    def make(factory):
        made.append((factory.settings.llm.base_url, page.talker()))
        return made[-1][1]

    monkeypatch.setattr(cascade.CascadeFactory, "__call__", make)
    session = await page.ring()
    assert await push(page, session, {**PUSH, "model": "talker"}) == (200, None)
    assert (await page.post(session, "accept", ACCEPT)).status == 200
    ((server, engine),) = made
    assert server == PUSH["llm"]["base_url"] and session.engine is engine
    assert set(session.places) == {
        "the gateway",
        "http://llm.example:8080/v1",
        "https://eleven.example:443/v1",
    }


@pytest.mark.asyncio
async def test_a_voice_is_taken_only_while_the_talk_rings(page):
    late = "decision_already_made"
    session = await page.ring()
    assert await push(page, session) == (200, None)
    await page.post(session, "accept", OWN)
    assert (await push(page, session))[:2] == (409, late)
    await page.post(session, "hangup")
    assert (await push(page, session))[:2] == (409, late)
    refused = await page.ring()
    await page.post(refused, "reject", {"status_code": 486})
    assert (await push(page, refused))[:2] == (409, late)
    assert not refused.pushed
    assert (await push(page, SID_2))[:2] == (404, "session_id_not_found")


@pytest.mark.asyncio
async def test_the_message_needs_the_gateways_key(page):
    session = await page.ring()
    refused = await push(page, session, Authorization="Bearer another-key")
    assert refused[:2] == (401, "invalid_api_key") and not session.pushed


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "change", json.loads((DATA / "refused_pushes.json").read_text()), ids=str
)
async def test_a_wrong_message_is_refused_at_its_field(page, change):
    session = await page.ring()
    status, code, message, param = await push(page, session, changed(PUSH, change))
    assert (status, code, param) == (400, "invalid_pipeline", change["at"])
    assert message.startswith(f"{change['at']} {change['reason']}")
    assert "tts-key" not in message and not session.pushed


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "raw", [b"", b"[]", b"{", b'"x"', b"\xff\xfe", b"[" * 60_000, b"{'a': 1}"]
)
async def test_what_is_no_message_is_refused(page, raw):
    session = await page.ring()
    response = await page.api.post(f"/v1/live/sessions/{session.id}/pipeline", data=raw)
    assert response.status == 400
    assert (await response.json())["error"]["code"] == "invalid_body"


@pytest.mark.asyncio
@pytest.mark.parametrize("chunked", [False, True])
async def test_a_message_has_a_size(page, chunked):
    session = await page.ring()
    url = f"/v1/live/sessions/{session.id}/pipeline"

    async def send(length: int):
        raw = json.dumps(PUSH).encode().ljust(length)

        async def pieces():
            for at in range(0, len(raw), 10_000):
                yield raw[at : at + 10_000]

        response = await page.api.post(url, data=pieces() if chunked else raw)
        return response.status, await response.read()

    assert await send(MAX_PUSH_BYTES) == (200, b"")
    status, body = await send(MAX_PUSH_BYTES + 1)
    assert status == 413
    assert json.loads(body)["error"]["code"] == "pipeline_too_large"


@pytest.mark.asyncio
async def test_a_gateway_without_the_pipeline_says_so(page):
    page.gateway.own_voices = False
    session = await page.ring()
    assert (await push(page, session))[:2] == (404, "no_pipeline")
    assert "pipeline" not in await (await page.api.get("/v1/models")).json()
    status, body = await create(page, pipeline=True)
    assert (status, body["error"]["code"]) == (404, "no_pipeline")


def test_the_ability_follows_what_is_installed(monkeypatch):
    config = Config("127.0.0.1", 1, (b"k",), "http://127.0.0.1:9", {}, {})
    for spec in (None, object()):
        monkeypatch.setattr("importlib.util.find_spec", lambda name, spec=spec: spec)
        assert Gateway(config).own_voices is (spec is not None)


@pytest.mark.asyncio
async def test_instructions_that_fill_the_window_end_the_talk_with_a_reason(page):
    session = await page.ring()
    await push(page, session)
    body = copy.deepcopy(OWN)
    body["session"]["instructions"] = "x" * 47_000
    response = await page.post(session, "accept", body)
    assert response.status == 400
    error = (await response.json())["error"]
    assert error["code"] == "instructions_too_long"
    assert (session.state, session.reject_status) == ("closed", 480)
    # The same instructions with a larger window.
    session = await page.ring()
    larger = changed(PUSH, {"set": ["llm.context_window", 16_000]})
    await push(page, session, larger)
    assert (await page.post(session, "accept", body)).status == 200


# -- places --------------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_pushed_voice_takes_places_at_its_own_servers(page):
    first, second = await page.ring(), await page.ring()
    assert await push(page, first) == (200, None)
    status, code, _, _ = await push(page, second)
    assert (status, code, second.state) == (409, "busy", "ringing")
    # The talk rings on: another voice may be pushed.
    elsewhere = changed(PUSH, {"set": ["llm.base_url", "http://other.example/v1"]})
    assert await push(page, second, elsewhere) == (200, None)
    # The number counts for the server, whoever says it.
    third = await page.ring()
    unlimited = changed(PUSH, {"drop": "llm.max_talks"})
    assert (await push(page, third, unlimited))[1] == "busy"
    await page.post(first, "accept", OWN)
    assert (await push(page, third, unlimited))[1] == "busy"
    # It goes with the talk that brought it.
    await page.post(first, "hangup")
    assert await push(page, third, unlimited) == (200, None)
    fourth = await page.ring()
    assert await push(page, fourth, unlimited) == (200, None)


@pytest.mark.asyncio
async def test_a_refused_message_leaves_the_voice_before_it(page):
    first, second = await page.ring(), await page.ring()
    elsewhere = changed(PUSH, {"set": ["llm.base_url", "http://other.example/v1"]})
    await push(page, first)
    await push(page, second, elsewhere)
    assert (await push(page, second))[1] == "busy"
    assert (await page.post(second, "accept", OWN)).status == 200
    assert "http://other.example:80/v1" in second.places


@pytest.mark.asyncio
async def test_installed_and_pushed_voices_share_a_server(page):
    server = PUSH["llm"]["base_url"]
    page.voices(talker=[(server, 1)], other=[])
    session = await page.ring()
    await page.post(session, "accept", ACCEPT)
    waiting = await page.ring()
    assert (await push(page, waiting))[1] == "busy"
    await page.post(session, "hangup")
    assert await push(page, waiting) == (200, None)
    late = await page.ring()
    assert (await page.post(late, "accept", ACCEPT)).status == 409


@pytest.mark.asyncio
async def test_a_page_may_ring_for_its_own_voice_while_the_installed_one_is_full(page):
    page.voices(talker=[("http://gpu.example/v1", 1)])
    assert (await create(page))[0] == 201
    status, body = await create(page, SID_2)
    assert (status, body["error"]["code"]) == (409, "busy")
    status, _ = await create(page, SID_2, pipeline=True)
    assert status == 201
    session = page.gateway.sessions[SID_2]
    assert await push(page, session) == (200, None)
    assert (await page.post(session, "accept", OWN)).status == 200
    # The installed voice is still asked for its place.
    third = "live_" + "e" * 32
    assert (await create(page, third, pipeline=True))[0] == 201
    response = await page.post(page.gateway.sessions[third], "accept", ACCEPT)
    assert response.status == 409


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "body", [{"pipeline": 1}, {"pipeline": True, "model": "talker"}]
)
async def test_a_create_says_plainly_which_voice_it_wants(page, body):
    status, answer = await create(page, **body)
    assert (status, answer["error"]["code"]) == (400, "invalid_pipeline")
    assert SID not in page.gateway.sessions


# -- a backup voice ----------------------------------------------------------------------------


def with_backup(change: dict | None = None, **backup) -> dict:
    """``PUSH`` with a backup on other servers; ``change`` is one line of a
    change to the whole message."""
    part = {**copy.deepcopy(VOICES[1]["push"]), "instructions": "Speak calmly."}
    for stage in ("stt", "llm", "tts"):
        part[stage]["base_url"] = f"http://night-{stage}.example/v1"
    message = {**PUSH, "backup": {**part, "model": "own:night-desk", **backup}}
    return changed(message, change) if change else message


def install(page, name: str, max_talks: int | None = None, **llm) -> None:
    """A cascade that stands in the gateway's configuration."""
    base = f"http://{name}.example/v1"
    raw = {stage: {"base_url": base, "model": "m"} for stage in ("stt", "llm", "tts")}
    raw["llm"] |= llm
    raw["tts"]["voice"] = "speaker-1"
    if max_talks:
        raw["llm"]["max_talks"] = max_talks
    settings = cascade.parse_settings(name, raw)
    page.gateway.engines[name] = cascade.CascadeFactory(settings)
    page.gateway.places.needs[name] = {
        server: most for server, most in page.gateway.engines[name].servers
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("pair", PAIRS, ids=[pair["name"] for pair in PAIRS])
async def test_a_voice_and_its_backup_are_taken_in_every_pair(page, pair):
    install(page, "cascade-gpu")
    install(page, "cascade-cpu")
    session = await page.ring()
    used = {} if pair["voice"] is None else VOICES[pair["voice"]]["push"]
    message = {**used, **pair["message"]}
    assert await push(page, session, message) == (200, None)
    voice = session.pushed[message["model"]]
    assert voice.first.name == message["model"]
    assert voice.backup.name == message["backup"]["model"]
    assert voice.accept["session"] == {
        "instructions": message["backup"]["instructions"],
        "audio": {"output": {"voice": message["backup"].get("voice", "")}},
    }
    accept = {"session": {**ACCEPT["session"], "model": message["model"]}}
    assert (await page.post(session, "accept", accept)).status == 200


@pytest.mark.asyncio
async def test_a_backup_the_gateway_does_not_have_is_named(page):
    page.gateway.engines["echo"] = lambda: None
    session = await page.ring()
    installed = {"model": "nobody", "instructions": ""}
    unknown = "model_not_found"
    status, code, _, param = await push(page, session, {**PUSH, "backup": installed})
    assert (status, code, param) == (400, unknown, "backup.model")
    first = {"model": "nobody", "backup": {"model": "talker", "instructions": ""}}
    status, code, _, param = await push(page, session, first)
    assert (status, code, param) == (400, unknown, "model")
    # A profile that is no cascade can neither hand a talk over nor take one.
    no_cascade = {**PUSH, "backup": {"model": "echo", "instructions": ""}}
    status, code, message, param = await push(page, session, no_cascade)
    assert (status, code, param) == (400, "invalid_pipeline", "backup.model")
    assert session.state == "ringing" and not session.pushed


@pytest.mark.asyncio
async def test_the_backups_instructions_are_checked_before_the_talk(page):
    session = await page.ring()
    small = {"set": ["backup.llm.context_window", 4096]}
    message = with_backup(small, instructions="Zimmer 47 ist frei. " * 1000)
    status, code, _, param = await push(page, session, message)
    assert (status, code, param) == (
        400,
        "instructions_too_long",
        "backup.instructions",
    )
    assert session.state == "ringing" and not session.pushed
    assert await push(page, session, with_backup(small)) == (200, None)


@pytest.mark.asyncio
async def test_a_first_voice_without_room_does_not_end_a_talk_with_a_backup(page):
    session = await page.ring()
    small = with_backup({"set": ["llm.context_window", 4096]})
    assert await push(page, session, small) == (200, None)
    long = {"session": {**OWN["session"], "instructions": "Zimmer 47. " * 2000}}
    assert (await page.post(session, "accept", long)).status == 200


@pytest.mark.asyncio
async def test_both_voices_hold_their_places_from_the_push_on(page):
    first, second, third = [await page.ring() for _ in range(3)]
    one_talk = with_backup({"set": ["backup.llm.max_talks", 1]})
    assert await push(page, first, one_talk) == (200, None)
    # Only the backup has no place: SRW may take the talk without one.
    free = changed(one_talk, {"set": ["llm.base_url", "http://other.example/v1"]})
    status, code, _, param = await push(page, second, free)
    assert (status, code, param) == (409, "busy", "backup")
    assert not second.pushed and set(second.places) == {"the gateway"}
    del free["backup"]
    assert await push(page, second, free) == (200, None)
    # The used voice has none: that is another answer.
    status, code, _, param = await push(page, third, one_talk)
    assert (status, code, param) == (409, "busy", None)
    await page.post(first, "accept", OWN)
    assert (await push(page, third, one_talk))[1] == "busy"
    await page.post(first, "hangup")
    assert await push(page, third, one_talk) == (200, None)


@pytest.mark.asyncio
async def test_a_server_both_voices_use_counts_once(page):
    server = PUSH["llm"]["base_url"]
    shared = with_backup({"set": ["backup.llm.base_url", server]})
    session = await page.ring()
    assert await push(page, session, shared) == (200, None)  # its max_talks is 1
    assert (await page.post(session, "accept", OWN)).status == 200


@pytest.mark.asyncio
async def test_after_the_switch_only_the_backups_places_are_held(page):
    session, waiting = await page.ring(), await page.ring()
    message = with_backup({"set": ["backup.llm.max_talks", 1]})
    await push(page, session, message)
    await page.post(session, "accept", OWN)
    assert (await push(page, waiting))[1] == "busy"
    backup = session.pushed["own:front-desk"].backup
    session.use_only(backup.name, backup.servers)
    assert await push(page, waiting) == (200, None)
    late = await page.ring()
    alone = {k: v for k, v in message["backup"].items() if k != "instructions"}
    assert (await push(page, late, alone))[1] == "busy"


@pytest.mark.asyncio
async def test_the_last_message_counts_with_or_without_a_backup(page):
    session = await page.ring()
    await push(page, session, with_backup())
    assert await push(page, session) == (200, None)
    (voice,) = session.pushed.values()
    assert isinstance(voice, cascade.CascadeFactory)
    assert not [server for server in session.places if "night-" in server]


# -- what the gateway keeps ------------------------------------------------------------------


@pytest.mark.asyncio
async def test_the_message_is_in_no_record_and_goes_with_the_talk(page, caplog):
    caplog.set_level(logging.DEBUG)
    session = await page.ring()
    session.record = True
    await push(page, session)
    assert session.rest_calls == [("pipeline", {})]
    assert "stt-key-one" not in json.dumps(session.snapshot())
    assert "key-one" not in repr(session.pushed["own:front-desk"].settings)
    await page.post(session, "accept", OWN)
    await page.post(session, "hangup")
    async with asyncio.timeout(5):
        while session.pushed or session.engine:
            await asyncio.sleep(0.01)
    assert "key-one" not in caplog.text and "voice of its own" in caplog.text


@pytest.mark.asyncio
async def test_a_talk_nobody_accepts_loses_its_voice_too(page):
    page.gateway.ringing_timeout_s = 0.2
    session = await page.ring()
    await push(page, session)
    async with asyncio.timeout(5):
        while session.pushed:
            await asyncio.sleep(0.01)
    assert session.close_reason == "expired"
