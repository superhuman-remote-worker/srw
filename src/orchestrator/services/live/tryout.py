"""A voice tried out in writing before anybody talks with it; browser_live_talk.md §4.11 step 3.

What is tested is the voice as it stands in the form (``live``: ``engine``,
``prompt``, ``test``), stored or not. SRW checks it like one that is saved, asks
for the rights of the person who tests, builds the texts with the functions of a
real talk (``instructions.build_live_voice``, ``admission.handoff_body``) and
gives them to the voice gateway with the sentences a caller might say
(``gateway.open_test``). A voice of three own models goes with them, keys and
all, as it does to a talk (``own_voices.py``). The gateway asks, answers for the
job and judges by rules; its lines go to the page as they come.

The quick check (``mode: quick``) is the same with sentences of the gateway's
own: does each server of the voice answer, and how fast. It knows the example,
whatever the voice keeps for its situations.

A talk with the voice (``mode: talk``) is checked and told the same, and is held in
``tryout_talk.py``.

No job, no live session and no journal is made; the one row a test leaves is its
use (``ledger.record_test_usage``).

What the assistant knows in a test (``test.knows``) is an example SRW ships
(``examples/``), a live automation of the tester, or texts of the voice's own.
"""

from __future__ import annotations

import asyncio
import copy
import functools
import logging
import time
from collections.abc import AsyncIterator, Mapping
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import yaml
from fastapi import HTTPException

from orchestrator.services.live.admission import LiveAdmission, handoff_body, too_long
from orchestrator.services.live.exchange import LivePinnedEndpoint, live_engine
from orchestrator.services.live.gateway import (
    GatewayRefused,
    OpenedTest,
    VoiceGatewayClient,
)
from orchestrator.services.live.inbound import LiveTaskRegistry
from orchestrator.services.live.instructions import (
    LiveVoice,
    LiveVoiceError,
    build_live_voice,
    is_gpt_live,
    with_default_voice,
)
from orchestrator.services.live.ledger import record_test_usage
from orchestrator.services.live.own_voices import a_gateway_for_own_voices
from orchestrator.services.live.saved_voice import VOICE, voice_of
from orchestrator.services.live.stream import HEARTBEAT_SECONDS, frame
from orchestrator.services.live.voices import (
    NamedVoice,
    VoiceRefused,
    check_engine,
    refuse_unusable_voice,
)
from shared.live_voice import Refused, build_push
from shared.live_voice.tryout import QUICK, RUNS, SITUATIONS
from shared.runtime.live.live_block import (
    LIVE_DRIVER,
    VOICE_TEST_KEY,
    engine_models,
    set_voice,
    without_test,
)

logger = logging.getLogger(__name__)

THIS_VOICE = "This voice"
#: Of a voice that names none, and whose gateway does not say it either.
_LANGUAGE = "de"
#: The mode of a talk, beside the two the gateway does in writing.
TALK = "talk"
ENGINE = "live.engine"
KNOWS_FIELD = f"live.{VOICE_TEST_KEY}.knows"
EXAMPLES = Path(__file__).parent / "examples"
#: The parts of a ``live`` block that say who the assistant is.
TEXTS = ("persona", "facts", "greeting")
#: Why GPT-Live cannot be tried here: it is one model at OpenAI that takes sound
#: over a talk and nothing else.
_ONLY_A_TALK = {
    SITUATIONS: (
        "no_text_test",
        "GPT-Live hears and speaks itself and takes no text, so it can only be tried "
        "in a talk.",
    ),
    QUICK: (
        "no_quick_check",
        "GPT-Live hears, thinks and speaks in one model at OpenAI: there is no "
        "recognition, talking model or voice to ask one by one. Whether its key "
        "works, how fast it answers and whether it hands over shows only in a talk.",
    ),
}
STOPPED = {
    "type": "finished",
    "reason": "stopped",
    "message": "The voice gateway stopped answering.",
}


@dataclass(frozen=True)
class VoiceTestDependencies:
    db: Any
    gateway: VoiceGatewayClient
    ledger: Any
    tasks: LiveTaskRegistry


@functools.lru_cache(maxsize=1)
def _examples() -> dict[str, dict[str, Any]]:
    return {
        path.stem: yaml.safe_load(path.read_text(encoding="utf-8"))
        for path in sorted(EXAMPLES.glob("*.yaml"))
    }


def examples() -> list[dict[str, Any]]:
    """``{name, title, language, test}`` of what SRW ships to test with."""
    return [
        {"name": name, **copy.deepcopy(example)}
        for name, example in _examples().items()
    ]


def _refusal(status: int, code: str, message: str, field: str = "") -> HTTPException:
    at = {"field": field} if field else {}
    return HTTPException(status, detail={"code": code, "message": message, **at})


@dataclass(frozen=True)
class Prepared:
    """A voice ready to be tried, in writing or in a talk with the gateway's
    stand-in."""

    model: str
    #: Where its gateway stands, with the key.
    engine: dict[str, Any] = field(repr=False)
    #: ``session`` and ``script`` of the gateway's message. A voice of three
    #: models of its own has its ``pipeline`` here, the message a talk gives it
    #: with. That holds keys: it is sent, and forgotten.
    voice: dict[str, Any] = field(repr=False)
    situations: list[dict[str, Any]]
    #: The same talk as a line's pod would get it (``admission.handoff_body``), for
    #: a voice that is no gateway's.
    handoff: dict[str, Any] = field(repr=False)
    language: str
    #: The three models of a voice of its own, whose ``model`` is only a name.
    models: tuple[str, ...] = ()


async def prepare(
    db: Any,
    gateway: VoiceGatewayClient,
    live: Any,
    *,
    user_id: str,
    mode: str = SITUATIONS,
) -> Prepared:
    """Check the draft and build what a talk with it would be told. Refuses
    (:class:`HTTPException`) what cannot be tried, with the field it is about."""
    from orchestrator.services.model_grants import resolve_model_grants

    if mode == QUICK:
        live = without_test(live)
    draft = refuse_unusable_voice({"driver": LIVE_DRIVER, "live": live})
    assert draft is not None  # it has a driver
    model = str(draft.engine.get("model") or "")
    grants = await resolve_model_grants(db, user_id=user_id, project_ids=[])
    try:
        usable = await check_engine(
            db,
            draft.engine,
            label=THIS_VOICE,
            line_model=None,
            grants=grants,
            user="you",
        )
        if is_gpt_live(model) and mode != TALK:
            raise _refusal(409, *_ONLY_A_TALK[mode], "live.engine.model")
        own, default_voice = usable.own, usable.default_voice
        if own is not None:
            draft = replace(draft, engine=own.engine)
        engine = await _gateway_of(db, model) if own is None else None
        language = draft.engine.get("language")
        if engine is not None and not language and not is_gpt_live(model):
            language = await _installed_language(gateway, engine, model)
        language = language or _LANGUAGE
        test, knows, automation = _what_it_knows(
            live.get(VOICE_TEST_KEY) or {}, language
        )
        if mode == SITUATIONS and not test.get("situations"):
            raise VoiceRefused(
                "Name at least one situation: a sentence a caller might say, and "
                "whether the voice must hand it over",
                field=f"live.{VOICE_TEST_KEY}.situations",
            )
        named = NamedVoice(voice=draft, label=THIS_VOICE, default_voice=default_voice)
        if automation is not None:
            voice = await _automations_voice(db, automation, named, user_id=user_id)
        else:
            entry = {"driver": LIVE_DRIVER, "live": knows}
            voice = with_default_voice(
                build_live_voice("voice", set_voice(entry, draft)), default_voice
            )
            if voice.cut:
                raise too_long(voice, None)
        handoff = _handoff(voice, model)
        message = _message(handoff, test)
        if engine is None:
            engine = await a_gateway_for_own_voices(
                db, gateway, label=THIS_VOICE, grants=grants
            )
            model = message["session"]["model"]
            message["pipeline"] = build_push(
                model, own.engine, own.servers, own.request_fields
            )
    except LiveVoiceError as exc:
        raise _refusal(422, "voice_refused", str(exc), KNOWS_FIELD) from None
    except Refused as exc:
        at = exc.at.removeprefix("engine.")
        raise _refusal(
            422, "voice_refused", f"{THIS_VOICE}: {exc}", f"{ENGINE}.{at}"
        ) from None
    except VoiceRefused as exc:
        if exc.code:
            raise _refusal(exc.status or 409, exc.code, str(exc), ENGINE) from None
        if exc.at:
            raise _refusal(422, "voice_refused", str(exc), f"live.{exc.at}") from None
        raise exc.answer() from None
    return Prepared(
        model=model,
        engine=engine,
        voice=message,
        situations=test.get("situations") or [],
        handoff=handoff,
        language=language,
        models=tuple(engine_models({"engine": own.engine})) if own else (),
    )


def _what_it_knows(
    test: Mapping[str, Any], language: str
) -> tuple[dict[str, Any], dict[str, Any], str | None]:
    """``(the test, the texts of the assistant, the automation)``. A voice without
    a test of its own gets the example in its language. An example brings its
    situations and answers where the test has none of its own."""
    knows = dict(test.get("knows") or {})
    automation = knows.pop("automation", None)
    if not knows and automation is None:
        knows = {"example": f"hotel-{language}"}
    if "example" in knows:
        example = _examples().get(knows["example"])
        if example is None:
            raise VoiceRefused(
                f"There is no example {knows['example']!r}; there are "
                f"{', '.join(_examples())}",
                field=f"{KNOWS_FIELD}.example",
            )
        own = {key: value for key, value in test.items() if value}
        test = {**example["test"], **own}
        knows = example["test"]["knows"]
    texts = {key: knows[key] for key in TEXTS if knows.get(key)}
    return dict(test), texts, automation


async def _automations_voice(
    db: Any, automation_id: str, named: NamedVoice, *, user_id: str
) -> LiveVoice:
    """The voice as this live automation's job would have it now, the draft in
    the place of its own. Only its owner may read the texts in it."""
    at = f"{KNOWS_FIELD}.automation"
    try:
        automation = await db.get_automation(str(UUID(automation_id)))
    except ValueError:
        automation = None
    if (
        automation is None
        or str(automation["owner_id"]) != user_id
        or automation.get("trigger_type") != "live"
    ):
        raise VoiceRefused(
            "The live automation this voice is tested with does not exist or is not "
            "yours. Choose another one, or texts of your own.",
            field=at,
        )
    try:
        voice = await voice_of(
            db,
            automation,
            # Its line is no part of a test: the draft fits the one it brings.
            {"config": {"model": named.voice.engine.get("model") or ""}},
            shape={**(automation.get("job_shape") or {}), VOICE: named},
        )
        assert voice is not None  # a named voice is refused, never left out
        if voice.cut:
            raise too_long(voice, None)
    except VoiceRefused as exc:
        raise VoiceRefused(str(exc), field=at) from None
    return voice


def _handoff(voice: LiveVoice, model: str) -> dict[str, Any]:
    return handoff_body(
        LiveAdmission(
            session={"id": "", "provider_session_id": ""},
            connector={"config": {"model": model}},
            sessions=None,  # type: ignore[arg-type]  # there is no session
            voice=voice,
        ),
        "",
    )


def _message(talk: Mapping[str, Any], test: Mapping[str, Any]) -> dict[str, Any]:
    """What the gateway needs of a voice: the accept of a talk, as the line's
    pod would send it, and what its stand-in for the job says."""
    return {
        "session": {
            "type": "live",
            "model": talk["model"],
            "instructions": talk["accept"]["instructions"],
            "audio": {"output": {"voice": talk["accept"]["voice"]}},
            "delegation": {"type": "client"},
        },
        "script": {
            "greeting": talk["greeting_instruction"],
            **{key: test[key] for key in ("answers", "answer") if test.get(key)},
        },
    }


async def _gateway_of(db: Any, model: str) -> dict[str, Any]:
    try:
        engine = await live_engine(db, model)
    except LivePinnedEndpoint as refusal:
        raise _refusal(409, "no_live_voice_model", str(refusal)) from None
    if engine is None:
        raise _refusal(
            409,
            "no_live_voice_model",
            f"The model {model!r} has no key (Admin → Models).",
        )
    return engine


async def _installed_language(
    gateway: VoiceGatewayClient, engine: Mapping[str, Any], model: str
) -> str | None:
    """What an installed voice speaks, as its gateway describes it."""
    try:
        about = await gateway.about(engine)
    except GatewayRefused as exc:
        raise _refusal(exc.status, exc.code, str(exc)) from None
    installed = about.installed.get(model, {}).get("engine")
    said = installed.get("language") if isinstance(installed, Mapping) else None
    return said if isinstance(said, str) else None


class VoiceTest:
    """A test that runs, for the one page that reads it."""

    def __init__(
        self,
        test: OpenedTest,
        dependencies: VoiceTestDependencies,
        *,
        voice: Prepared,
        mode: str,
        user_id: str,
    ):
        self._test = test
        self._dependencies = dependencies
        # Without its message, which may hold keys.
        self._model, self._models = voice.model, voice.models
        self._mode, self._user_id = mode, user_id
        self._started = time.monotonic()
        self._requests = 0
        self._usage: dict[str, int] = {}

    async def events(self) -> AsyncIterator[str]:
        """The gateway's lines as server-sent events. When the page leaves, the
        test ends and its use is written all the same."""
        lines = self._test.lines()
        reading: asyncio.Future | None = None
        try:
            last = None
            while True:
                reading = reading or asyncio.ensure_future(anext(lines, None))
                done, _ = await asyncio.wait({reading}, timeout=HEARTBEAT_SECONDS)
                if not done:
                    yield ": heartbeat\n\n"
                    continue
                line, reading = reading.result(), None
                if line is None:
                    break
                last = line["type"]
                self._count(line)
                yield frame(last, line)
            if last != "finished":
                yield frame("finished", STOPPED)
        finally:
            # Not here: a page that left cancels whatever this waits for.
            self._dependencies.tasks.start(f"voice-test-{uuid4()}", self._end(reading))

    def _count(self, line: Mapping[str, Any]) -> None:
        """What was asked so far; the last line has the whole of it."""
        requests, usage = line.get("requests"), line.get("usage")
        whole = line["type"] == "finished"
        if isinstance(requests, int):
            self._requests = requests + (0 if whole else self._requests)
        for name in ("prompt_tokens", "completion_tokens"):
            tokens = usage.get(name) if isinstance(usage, dict) else None
            if isinstance(tokens, int):
                self._usage[name] = tokens + (0 if whole else self._usage.get(name, 0))

    async def _end(self, reading: asyncio.Future | None) -> None:
        seconds = time.monotonic() - self._started
        if reading is not None:
            reading.cancel()
            await asyncio.gather(reading, return_exceptions=True)
        try:
            await self._test.aclose()
        finally:
            await record_test_usage(
                self._dependencies.ledger,
                self._dependencies.db,
                test_id=str(uuid4()),
                model=self._model,
                mode=self._mode,
                models=self._models,
                user_id=self._user_id,
                seconds=seconds,
                requests=self._requests,
                usage=self._usage,
            )


async def start_test(
    dependencies: VoiceTestDependencies,
    live: Any,
    *,
    user_id: str,
    runs: int = RUNS,
    mode: str = SITUATIONS,
) -> VoiceTest:
    """Start a test of the voice in the form, or refuse it."""
    prepared = await prepare(
        dependencies.db, dependencies.gateway, live, user_id=user_id, mode=mode
    )
    message = {**prepared.voice, "situations": prepared.situations, "runs": runs}
    if mode == QUICK:
        message = {
            **{k: v for k, v in prepared.voice.items() if k != "script"},
            "mode": QUICK,
        }
    try:
        test = await dependencies.gateway.open_test(prepared.engine, message)
    except GatewayRefused as refusal:
        raise _refusal(refusal.status, refusal.code, str(refusal)) from None
    return VoiceTest(test, dependencies, voice=prepared, mode=mode, user_id=user_id)


__all__ = [
    "TALK",
    "Prepared",
    "VoiceTest",
    "VoiceTestDependencies",
    "examples",
    "prepare",
    "start_test",
]
