"""What SRW asks a voice to say at once, per engine (shared.runtime.live.say_now).

GPT-Live gets the wording it was heard to follow; a voice of SRW's gateway gets
the text as it was before there was one, byte for byte: its judged sets were made
with it, and the gateway puts "follow it now" before such a text itself.
"""

from __future__ import annotations

from types import SimpleNamespace
from uuid import uuid4

import pytest

from agent.subagents.live import LiveSessionSettings
from orchestrator.services.live.admission import LiveAdmission, handoff_body
from orchestrator.services.live.direct import create_request
from orchestrator.services.live.instructions import build_live_voice
from shared.runtime.live.contract import MAX_APPEND_CHARS
from shared.runtime.live.say_now import say_exactly_now, say_now

GPT_LIVE = ["gpt-live-1", "gpt-live-1.1", "gpt-live-1.2", " GPT-Live-1.2 "]
GATEWAY = ["cascade-gpu-rocm", "own:Front desk", "", None]
OPENS, ENDS = "Begin immediately", " Then pause and listen."


def _live(**live) -> dict:
    return {"live": {"persona": "You are the desk.", **live}}


def _handoff(model: str, **live) -> dict:
    """What the pod of a line with ``model`` gets for a job with this ``live``."""
    return handoff_body(
        LiveAdmission(
            session={"id": uuid4(), "provider_session_id": "rtc_1"},
            connector={"config": {"model": model}},
            voice=build_live_voice("voice", _live(**live)),
            sessions=SimpleNamespace(),
        ),
        str(uuid4()),
    )


def _spoken(model: str, **live) -> dict[str, str]:
    """Every text SRW has said aloud at once, by who sends it."""
    body = _handoff(model, **live)
    settings = LiveSessionSettings.from_config(
        {
            "live_session": {
                "session_id": "s",
                "endpoint_url": "http://pod",
                "model": body["model"],
            }
        },
        _live(**live),
    )
    return {
        "greeting": body["greeting_instruction"],
        "idle": body["idle_instruction"],
        "waiting": body["waiting_instruction"],
        "fallback": body["texts"]["fallback"],
        "follow_up": settings.follow_up,
        "goodbye": settings.goodbye,
    }


class TestGptLive:
    @pytest.mark.parametrize("model", GPT_LIVE)
    def test_every_text_begins_at_once_and_ends_with_the_pause(self, model):
        for name, text in _spoken(model).items():
            assert text.startswith(OPENS + ": "), name
            assert text.endswith(ENDS), name
            assert text.count(OPENS) == text.count("listen.") == 1, name
            assert len(text) <= MAX_APPEND_CHARS, name

    def test_a_jobs_own_words_get_it_too(self):
        texts = {
            "fallback": "Sag, dass Frau Beispiel zurückruft.",
            "follow_up": "Say that room 7741 is noted",
            "goodbye": "Auf Wiederhören!",
        }
        said = _spoken("gpt-live-1.2", greeting="Pension 7741, guten Tag.", texts=texts)
        assert said["greeting"] == (
            'Begin immediately and say exactly: "Pension 7741, guten Tag."'
            " Then pause and listen."
        )
        assert said["fallback"] == (
            "Begin immediately: Sag, dass Frau Beispiel zurückruft."
            " Then pause and listen."
        )
        # A sentence without its full stop does not run into the next one.
        assert said["follow_up"] == (
            "Begin immediately: Say that room 7741 is noted. Then pause and listen."
        )
        assert said["goodbye"] == (
            "Begin immediately: Auf Wiederhören! Then pause and listen."
        )

    def test_a_page_talk_opens_with_the_greeting_as_measured(self):
        body = _handoff("gpt-live-1.2", greeting="Guten Tag, 7741.")
        [message] = create_request(body, "v=0")["session"]["input"]
        assert message["role"] == "developer"
        assert message["content"][0]["text"] == (
            'Begin immediately and say exactly: "Guten Tag, 7741." Then pause and listen.'
        )

    def test_a_long_text_loses_its_end_and_not_the_pause(self):
        text = say_now("Ein Satz. " * 200, "gpt-live-1")
        assert len(text) <= MAX_APPEND_CHARS
        assert text.startswith("Begin immediately: Ein Satz.")
        assert text.endswith("Ein Satz. Then pause and listen.")

    def test_a_text_that_says_nothing_stays_empty(self):
        """The driver says nothing for it, as before."""
        assert say_now("  ", "gpt-live-1") == ""


class TestAVoiceOfTheGateway:
    @pytest.mark.parametrize("model", GATEWAY)
    def test_the_texts_are_those_its_sets_were_judged_with(self, model):
        assert _spoken(model or "") == {
            "greeting": "Greet the person now in one short sentence, in the language "
            "you speak with them: say that you are an AI assistant and ask how you "
            "can help. Then listen.",
            "idle": "The line has been quiet for a while. If you told the caller you "
            "would check something and have not delegated it yet, delegate it now. "
            "Otherwise say one short sentence: ask whether the caller is still there, "
            "or briefly repeat your last question.",
            "waiting": "Tell the caller in one short sentence that the answer to their "
            "last request takes a little longer, that you will tell them as soon as "
            "you have it, and that they can ask something else meanwhile. Do not guess "
            "the answer, and do not delegate the request again.",
            "fallback": "Tell the caller: I have noted your request. A colleague will "
            "get back to you as soon as possible.",
            "follow_up": "Tell the caller that the request is noted, that it will be "
            "handled after this conversation, and that they will hear back.",
            "goodbye": "Say a short, polite goodbye to the caller now and tell them "
            "that the conversation is ending.",
        }

    @pytest.mark.parametrize("model", GATEWAY)
    def test_a_jobs_own_words_stay_as_they_are(self, model):
        texts = {key: f"{key} 7741" for key in ("fallback", "follow_up", "goodbye")}
        said = _spoken(model or "", greeting="Hallo 7741.", texts=texts)
        assert {key: said[key] for key in texts} == texts
        assert said["greeting"] == (
            'Greet the caller now with exactly these words, then listen: "Hallo 7741."'
        )
        assert say_now("Say x.", model) == "Say x."
        assert say_exactly_now("x", model).startswith("Greet the caller now")

    def test_a_job_from_before_the_model_was_named(self):
        """Its session block has no ``model``: today's text."""
        settings = LiveSessionSettings.from_config(
            {"live_session": {"session_id": "s", "endpoint_url": "http://pod"}},
            _live(texts={"goodbye": "Bye 7741."}),
        )
        assert settings.goodbye == "Bye 7741."
