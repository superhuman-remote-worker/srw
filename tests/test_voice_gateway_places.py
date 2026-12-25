"""Talks at once per model server, and engines loaded at the start; browser_live_talk.md §4.2."""

from __future__ import annotations

import asyncio
import threading
from types import SimpleNamespace

import pytest
import pytest_asyncio
import yaml
from aiohttp.test_utils import TestServer

from tests.test_voice_gateway_audio_socket import CREATE, SID, create
from tests.test_voice_gateway_channels import ACCEPT, Page
from tests.test_voice_gateway_config import config_file  # noqa: F401
from voice_gateway.config import Config, ConfigError, load_config
from voice_gateway.engines import build_engines
from voice_gateway.places import Places
from voice_gateway.server import Gateway
from voice_gateway.session import ProtocolError

GPU, CLOUD = "http://gpu.example:8000/v1", "https://cloud.example/v1"


class House:
    """Places over sessions that are only a state."""

    def __init__(self, max_sessions=None, **voices):
        self.sessions = {}
        engines = {
            name: SimpleNamespace(servers=needs) for name, needs in voices.items()
        }
        self.places = Places(engines, self.sessions, max_sessions)

    def talk(self, model=None):
        sid = f"live_{len(self.sessions)}"
        session = SimpleNamespace(id=sid, state="ringing", places=frozenset())
        self.places.take(session, model)
        self.sessions[sid] = session
        return session

    def full(self, model=None) -> bool:
        before = len(self.sessions)
        try:
            self.talk(model)
        except ProtocolError as exc:
            assert (exc.status, exc.code) == (409, "busy")
            assert len(self.sessions) == before
            return True
        self.sessions.popitem()
        return False


def test_without_numbers_there_is_no_limit():
    house = House(a=[(GPU, None), (CLOUD, None)], b=[])
    for _ in range(50):
        house.talk("a")
    assert not house.full("a") and not house.full()


def test_a_talk_needs_a_place_at_every_server():
    house = House(a=[(GPU, 2), (CLOUD, 3)], b=[(CLOUD, None)], c=[])
    house.talk("a"), house.talk("a")
    assert house.full("a") and not house.full("b")
    house.talk("b")
    assert house.full("b") and not house.full("c")


@pytest.mark.parametrize(
    "same", ["http://gpu.example:8000/v1/", "http://GPU.example:8000/v1"]
)
def test_profiles_share_the_places_of_a_server(same):
    house = House(a=[(GPU, 3)], b=[(same, 2)], c=[("http://gpu.example:8001/v1", 1)])
    house.talk("a"), house.talk("b")
    assert house.full("a") and house.full("b")  # the smaller number holds
    assert not house.full("c")


def test_a_server_that_does_two_stages_counts_a_talk_once():
    house = House(a=[(GPU, 1), (GPU, None), (GPU, 1)])
    assert not house.full("a")
    house.talk("a")
    assert house.full("a")


def test_a_closed_session_has_no_place():
    house = House(a=[(GPU, 1)])
    session = house.talk()
    assert house.full()
    session.state = "active"
    assert house.full()
    session.state = "closed"
    assert not house.full()


def test_with_several_voices_one_with_room_is_enough_to_ring():
    house = House(a=[(GPU, 1)], b=[(CLOUD, 1)])
    house.talk("a")
    ringing = house.talk()
    with pytest.raises(ProtocolError):
        house.places.take(ringing, "a")
    house.places.take(ringing, "b")
    assert house.full()


def test_the_accept_may_name_another_voice():
    house = House(a=[(GPU, 1)], b=[(CLOUD, 1)])
    session = house.talk("a")
    house.places.take(session, "a")  # its own place is not in its way
    house.places.take(session, "b")
    assert not house.full("a") and house.full("b")


def test_the_gateway_may_have_a_limit_of_its_own():
    house = House(max_sessions=2, a=[(GPU, 5)], b=[])
    house.talk("a"), house.talk()
    assert house.full("a") and house.full("b") and house.full()


def cascade(**limits) -> dict:
    def stage(name, **more):
        given = {"max_talks": limits[name]} if name in limits else {}
        return {"base_url": f"http://{name}.example/v1", "model": "m", **given, **more}

    return {
        "engine": "cascade",
        "stt": stage("stt"),
        "llm": stage("llm"),
        "tts": stage("tts", voice="v"),
    }


def test_a_stage_says_how_many_talks_its_server_takes(monkeypatch):
    monkeypatch.setattr("importlib.util.find_spec", lambda name: object())
    engines = build_engines({"local": cascade(tts=1, llm=7)})
    assert set(engines["local"].servers) == {
        ("http://stt.example/v1", None),
        ("http://llm.example/v1", 7),
        ("http://tts.example/v1", 1),
    }
    for wrong in (0, True, "1", 1.0):
        with pytest.raises(ConfigError, match="profile local: tts.max_talks|max_talks"):
            build_engines({"local": cascade(tts=wrong)})


def test_max_sessions_is_a_config_key(config_file):  # noqa: F811
    path, raw = config_file
    assert load_config(path).max_sessions is None
    path.write_text(yaml.safe_dump({**raw, "max_sessions": 4}))
    assert Gateway(load_config(path)).places.limits == {"the gateway": 4}
    for wrong in (0, -1, True, "4"):
        path.write_text(yaml.safe_dump({**raw, "max_sessions": wrong}))
        with pytest.raises(ConfigError, match="max_sessions must be"):
            load_config(path)


# -- over the API ------------------------------------------------------------------------


@pytest_asyncio.fixture
async def page():
    channel = await Page().open()
    yield channel
    await channel.close()


@pytest.mark.asyncio
async def test_asking_again_takes_no_second_place(page):
    page.voices(talker=[(GPU, 1)])
    first = await create(page)
    assert first[0] == 201 and await create(page) == first
    status, body = await create(page, "live_" + "f" * 32)
    assert (status, body["error"]["code"]) == (409, "busy")
    assert body["error"]["message"] == (
        "Every place for a talk is taken. Please try again later."
    )
    session = page.gateway.sessions[SID]
    assert (await page.post(session, "accept", ACCEPT)).status == 200
    assert await create(page) == first


@pytest.mark.asyncio
async def test_a_create_may_name_the_profile_to_be_sure_of_its_place(page):
    page.voices(talker=[(GPU, 1)], other=[])
    body = {**CREATE, "model": "talker"}
    assert (await page.api.post("/v1/live/sessions", json=body)).status == 201
    response = await page.api.post("/v1/live/sessions", json=body)
    assert response.status == 409
    response = await page.api.post("/v1/live/sessions", json={**body, "model": "other"})
    assert response.status == 201
    response = await page.api.post("/v1/live/sessions", json={**body, "model": "none"})
    assert response.status == 400
    assert (await response.json())["error"]["code"] == "model_not_found"


@pytest.mark.asyncio
async def test_a_page_is_told_that_the_voice_is_full(page):
    page.voices(talker=[(GPU, 1)], other=[])
    taken = await page.ring()
    await page.post(taken, "accept", ACCEPT)
    late = await page.ring()
    await page.post(late, "accept", ACCEPT)
    await page.connect(late)
    assert page.told[late.id] == [{"type": "closed", "reason": "busy"}]


# -- the start ------------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_engines_are_loaded_before_the_first_way_in_opens():
    order = []

    class Engine:
        def preload(self):
            order.append(
                ("loaded", threading.current_thread() is threading.main_thread())
            )

    class Source:
        async def start(self, gateway):
            order.append("open")

    config = Config("127.0.0.1", 1, (b"k",), "http://127.0.0.1:9", {}, {})
    gateway = Gateway(
        config, sources=[Source()], engines={"a": Engine(), "b": object()}
    )
    assert order == []
    async with asyncio.timeout(5), TestServer(gateway.app):
        assert order == [("loaded", False), "open"]
