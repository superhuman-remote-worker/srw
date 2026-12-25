"""HTTP adapters for trying a voice out; browser_live_talk.md §4.11 step 3.

They stand beside the voices they are for: a voice is an expert
(``routers/expert_catalog.py``), and saving one asks for the same rights.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Annotated, Any, Literal

from fastapi import APIRouter, Depends, Request
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, ConfigDict, Field

from orchestrator.services.live.direct import MAX_OFFER_CHARS
from orchestrator.services.live.tryout import (
    VoiceTestDependencies,
    examples,
    start_test,
)
from orchestrator.services.live.tryout_talk import start_talk
from shared.live_voice.tryout import MAX_RUNS, RUNS

router = APIRouter()


@dataclass(frozen=True)
class VoiceTestRouteDependencies:
    tests: VoiceTestDependencies
    require_approved_user: Callable[[Request], Awaitable[dict[str, Any]]]


def get_dependencies(request: Request) -> VoiceTestRouteDependencies:
    return request.app.state.voice_test_dependencies_factory()


Deps = Annotated[VoiceTestRouteDependencies, Depends(get_dependencies)]


class VoiceTestStart(BaseModel):
    model_config = ConfigDict(extra="forbid")
    #: The ``live`` block as it stands in the form, whether it is stored or not.
    live: dict[str, Any]
    #: ``quick``: one look at each server of the voice, with fixed sentences.
    mode: Literal["situations", "quick"] = "situations"
    #: How often each situation is asked.
    runs: int = Field(RUNS, ge=1, le=MAX_RUNS)


class VoiceTalkStart(BaseModel):
    model_config = ConfigDict(extra="forbid")
    #: As in a test in writing.
    live: dict[str, Any]
    #: The page's WebRTC offer (SDP) with its microphone in it, for GPT-Live. It is
    #: passed on to OpenAI and kept nowhere.
    offer: str | None = Field(None, max_length=MAX_OFFER_CHARS)


@router.get("/api/experts/voice-tests")
async def list_voice_test_examples(request: Request, *, deps: Deps) -> dict[str, Any]:
    """What SRW ships to try a voice out with: ``examples``, each with a
    ``name`` (``live.test.knows.example``), a ``title``, its ``language`` and the
    whole ``test`` block, for a person to read and to change."""
    await deps.require_approved_user(request)
    return {"examples": examples(), "runs": RUNS, "max_runs": MAX_RUNS}


@router.post("/api/experts/voice-tests")
async def start_voice_test(
    request: Request, body: VoiceTestStart, *, deps: Deps
) -> StreamingResponse:
    """Try a voice out in writing: the sentences of ``live.test`` go through its
    talking model, ``runs`` times each, and are judged by rules. With ``mode:
    quick`` the voice speaks a fixed sentence, the recognition reads it, and the
    talking model answers. Nothing is stored and no job starts; the caller pays
    for its use.

    Wire (``text/event-stream``), as the voice gateway says it
    (``docs/voice-gateway.md``, "Trying a voice out"):
        ``event: started``  → how many situations and runs, and ``not_tested``
        ``event: run``      → one sentence once: what the voice did, and whether
            that was ``right``
        ``event: step``     → the same for one step of the quick check
        ``event: finished`` → ``{reason, message, …}`` (terminal)
    Closing the connection ends the test.

    ``422`` for a voice that cannot be used, with the ``field``; ``409`` for one
    that can only be tried in a talk (GPT-Live) or a gateway that is busy with
    calls or with another test.
    """
    user = await deps.require_approved_user(request)
    test = await start_test(
        deps.tests,
        body.live,
        user_id=str(user["id"]),
        runs=body.runs,
        mode=body.mode,
    )
    return StreamingResponse(
        test.events(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@router.post("/api/experts/voice-tests/talk", status_code=201)
async def start_voice_talk(
    request: Request, body: VoiceTalkStart, *, deps: Deps
) -> dict[str, Any]:
    """Talk with a voice before it is saved. Nothing is stored and no job starts:
    what the voice hands over gets a prepared answer from ``live.test`` after
    ``delay_s``. The talk ends by itself after ``max_duration_s``; the caller pays
    for its use.

    ``transport`` is that of ``POST /api/automations/{id}/live-sessions``. Over the
    gateway's socket the page is also told how long each turn took (``timing`` in
    ``docs/voice-gateway.md``).

    ``409`` with ``offer_required`` for GPT-Live without an ``offer``, and for a
    gateway that is busy with calls or with another test (``test_running``);
    ``422`` for a voice that cannot be used, with the ``field``; ``502`` when its
    provider refused the talk.
    """
    user = await deps.require_approved_user(request)
    return await start_talk(
        deps.tests, body.live, offer=body.offer, user_id=str(user["id"])
    )
