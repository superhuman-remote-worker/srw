"""A live job's own voice in the resolved configuration, and the text the
engine gets (browser_live_talk.md §4.11 step 2 "How a job names its voice",
"The prompt in two parts"). The database, the access rules and the ways in are
proven in ``test_live_voices_postgres.py``."""

from __future__ import annotations

import copy
from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any
from uuid import UUID

import pytest

from orchestrator.services.config_resolver import resolve_config
from orchestrator.services.live.admission import (
    LiveAdmission,
    LiveVoiceGone,
    frozen_live_voice,
    handoff_body,
)
from orchestrator.services.live.instructions import (
    DEFAULT_GREETING_INSTRUCTION,
    GPT_LIVE_1_RULES,
    LIVE_VOICE_RULES,
    MAX_INSTRUCTION_CHARS,
    LiveVoiceError,
    build_live_voice,
    greeting_instruction,
    session_instructions,
    talk_model,
)
from shared.runtime.live.live_block import Voice, find_live_entry
from tests._live_expert_golden import CASES, DB_REFS, VOICE_ID, _HOTEL_VOICE, _desk

CALM = Voice(
    engine={"model": "cascade-de", "voice": "de-3"},
    prompt="Speak slowly, in short sentences.",
)
BRISK = Voice(engine={"model": "cascade-en"}, prompt="Be brisk. No small talk.")
SILENT = Voice(engine={"model": "gpt-live-1.1", "voice": "cedar"})
CALL = datetime(2026, 12, 24, 9, 30, tzinfo=timezone.utc)
CONNECTOR = "55555555-5555-4555-8555-555555555555"


def resolve(expert: dict[str, Any], **voice: Any) -> dict[str, Any]:
    return resolve_config(
        base_config_name="worker_base",
        expert_row={"config": copy.deepcopy(expert), "prompts": {}},
        expert_type="worker",
        db_refs=copy.deepcopy(DB_REFS),
        **voice,
    )["agent"]


def spoken(agent: dict[str, Any], line_model: str, *, briefing: str = "") -> str:
    """The instructions the line's pod is given."""
    admission = LiveAdmission(
        session={"id": "s", "provider_session_id": "rtc_1"},
        connector={"id": UUID(CONNECTOR), "config": {"model": line_model}},
        sessions=SimpleNamespace(),
        voice=frozen_live_voice(agent, briefing=briefing),
        briefing=briefing,
    )
    return handoff_body(admission, "j", now=CALL)["accept"]["instructions"]


class TestTheStepInTheResolver:
    DESK = CASES["inline_voice_beside_an_ordinary_subagent"]["expert"]

    def test_engine_and_prompt_change_and_nothing_else(self):
        before, after = resolve(self.DESK), resolve(self.DESK, voice=CALM)
        live = after["subagents"]["roster"]["voice"]["live"]
        assert (live.pop("engine"), live.pop("prompt")) == (CALM.engine, CALM.prompt)
        # The engine speaks now, so the entry's other model goes.
        assert before["subagents"]["roster"]["voice"].pop("llm")
        assert after == before

    def test_an_entry_that_refers_to_a_stored_voice_keeps_its_own_texts(self):
        desk = CASES["voice_by_reference"]["expert"]
        live = find_live_entry(resolve(desk, voice=CALM))[1]["live"]
        stored = DB_REFS[VOICE_ID]["config"]["live"]
        assert live["greeting"] == stored["greeting"]
        assert (live["engine"], live["prompt"]) == (CALM.engine, CALM.prompt)

    def test_an_expert_without_one_gets_an_entry_and_keeps_its_subagents(self):
        desk = _desk({"voice": {"description": "Looks things up."}}, default="voice")
        agent = resolve(desk, voice=CALM)
        assert list(agent["subagents"]["roster"]) == ["voice", "live-voice"]
        name, entry = find_live_entry(agent)
        assert name == "live-voice"
        assert entry["live"] == {"engine": CALM.engine, "prompt": CALM.prompt}
        assert (entry["isolation"], entry["write_policy"]) == ("shared", "none")
        bare = resolve({"phases": True, "llm": {"model": "m"}}, voice=CALM)
        assert find_live_entry(bare)[0] == "voice"

    def test_of_two_live_entries_the_one_that_speaks_is_left(self):
        two = CASES["two_voices_and_a_default"]["expert"]
        agent = resolve(two, voice=CALM)
        assert list(agent["subagents"]["roster"]) == ["night"]
        assert find_live_entry(agent)[1]["live"]["engine"] == CALM.engine

    def test_an_own_entry_that_is_gone_gets_no_replacement(self):
        """Its greeting and its facts would be gone without a word."""
        gone = {"$ref": "33333333-3333-4333-8333-333333333333", "driver": "live"}
        agent = resolve(_desk({"voice": gone}), voice=CALM)
        assert find_live_entry(agent) is None
        with pytest.raises(LiveVoiceGone, match="33333333-3333"):
            frozen_live_voice(agent)

    def test_the_jobs_text_alone_leaves_the_experts_voice(self):
        own = {**_HOTEL_VOICE["live"], "engine": {"model": "cascade-de"}}
        desk = _desk({"voice": {**_HOTEL_VOICE, "live": own}})
        live = find_live_entry(resolve(desk, voice_prompt="The lift is broken."))[1]
        assert live["live"] == {**own, "voice_prompt": "The lift is broken."}

    @pytest.mark.parametrize("case", list(CASES))
    def test_without_the_fields_nothing_changes(self, case):
        """Every recorded case, asked with both arguments and without them."""
        expert = CASES[case]["expert"]
        try:
            before = resolve(expert)
        except ValueError as refusal:
            with pytest.raises(type(refusal), match="driver: live"):
                resolve(expert, voice=None, voice_prompt="")
        else:
            assert resolve(expert, voice=None, voice_prompt="") == before


class TestThePromptInTwoParts:
    DESK = _desk({"voice": _HOTEL_VOICE})

    @pytest.mark.parametrize(
        ("line", "model"),
        [("gpt-live-1", "gpt-live-1.1"), ("cascade-de", "cascade-en")],
    )
    def test_two_voices_on_one_desk_differ_in_how_they_speak_alone(self, line, model):
        def text(prompt: str) -> str:
            voice = Voice(engine={"model": model}, prompt=prompt)
            agent = resolve(self.DESK, voice=voice, voice_prompt="Room 12 is closed.")
            return spoken(agent, line)

        calm, brisk, silent = text(CALM.prompt), text(BRISK.prompt), text("")
        assert f"\n\n## How you speak\n{CALM.prompt}\n\n" in calm
        assert calm.replace(CALM.prompt, BRISK.prompt) == brisk
        assert calm.replace(f"## How you speak\n{CALM.prompt}\n\n", "") == silent
        assert (GPT_LIVE_1_RULES in calm) == (line == "gpt-live-1")

    def test_a_voice_without_a_prompt_does_not_inherit_the_one_before(self):
        own = {**_HOTEL_VOICE["live"], "engine": CALM.engine, "prompt": CALM.prompt}
        desk = _desk({"voice": {**_HOTEL_VOICE, "live": own}})
        assert CALM.prompt in spoken(resolve(desk), "cascade-de")
        text = spoken(resolve(desk, voice=SILENT), "gpt-live-1")
        assert "How you speak" not in text and CALM.prompt not in text

    def test_the_order_of_the_parts(self):
        agent = resolve(self.DESK, voice=CALM, voice_prompt="Room 12 is closed.")
        text = spoken(agent, "gpt-live-1", briefing="The guest is in the lobby.")
        parts = [
            "You are the front desk of a small hotel.",
            "## Facts\nBreakfast is from seven to ten.",
            "Room 12 is closed.",
            f"## How you speak\n{CALM.prompt}",
            LIVE_VOICE_RULES,
            GPT_LIVE_1_RULES,
            "The guest is in the lobby.",
            "## Date and time",
        ]
        places = [text.index(part) for part in parts]
        assert places == sorted(places)

    def test_a_job_without_the_new_parts_gets_the_text_it_got_before(self):
        for persona, facts in (("P", "F"), ("P", ""), ("", "")):
            assert session_instructions(persona, facts) == (
                f"{persona}\n\n## Facts\n{facts}\n\n{LIVE_VOICE_RULES}"
            )

    def test_empty_parts_are_left_out_beside_a_jobs_text(self):
        assert session_instructions("", "", voice_prompt="Q").startswith(
            f"Q\n\n{LIVE_VOICE_RULES}"
        )
        assert session_instructions("P", "", voice_prompt="Q", prompt="S").startswith(
            f"P\n\nQ\n\n## How you speak\nS\n\n{LIVE_VOICE_RULES}"
        )


class TestTheBudget:
    @staticmethod
    def _voice(**live: Any):
        return build_live_voice("voice", {"live": {"greeting": "Hi.", **live}})

    def test_what_fits_is_not_cut(self):
        assert self._voice(persona="P", facts="F" * 40_000).cut == 0

    def test_the_facts_are_cut_first_then_the_jobs_text(self):
        voice = self._voice(facts="F" * 30_000, voice_prompt="Q" * 20_000)
        assert "Q" * 20_000 in voice.instructions
        assert 0 < voice.cut < 30_000
        both = self._voice(facts="F" * 5_000, voice_prompt="Q" * 60_000)
        assert "F" not in both.instructions.split("## Rules")[0]
        assert both.cut > 5_000 and "Q" * 20_000 in both.instructions

    def test_the_cut_text_with_everything_added_later_fits_exactly(self):
        text = self._voice(facts="F" * 90_000, prompt="S" * 900).instructions
        assert len(text) < MAX_INSTRUCTION_CHARS
        assert len(self._voice(facts="F" * 95_000, prompt="S").instructions) == (
            len(text)
        )

    def test_what_cannot_be_cut_is_refused(self):
        with pytest.raises(
            LiveVoiceError, match="voice's prompt exceed .* by \\d+ char"
        ):
            self._voice(persona="P" * 30_000, prompt="S" * 30_000)


class TestTheHandoff:
    def _body(self, line_model: str, **live: Any) -> dict[str, Any]:
        admission = LiveAdmission(
            session={"id": "s", "provider_session_id": "rtc_1"},
            connector={"id": UUID(CONNECTOR), "config": {"model": line_model}},
            sessions=SimpleNamespace(),
            voice=build_live_voice("voice", {"live": live}),
        )
        return handoff_body(admission, "j", now=CALL)

    def test_an_installed_voice_speaks_on_a_gateway_line(self):
        body = self._body("cascade-de", engine={"model": "cascade-en", "voice": "en-2"})
        assert (body["model"], body["accept"]["voice"]) == ("cascade-en", "en-2")

    def test_a_gpt_live_line_keeps_its_version(self):
        body = self._body(
            "gpt-live-1",
            engine={"model": "gpt-live-1.1", "voice": "ash", "speech_eagerness": "low"},
        )
        assert (body["model"], body["accept"]["voice"]) == ("gpt-live-1", "ash")
        assert body["accept"]["speech_eagerness"] == "low"

    @pytest.mark.parametrize(
        ("line", "engine", "speaks"),
        [
            ("gpt-live-1", {"model": "gpt-live-1.1"}, "gpt-live-1.1"),
            ("gpt-live-1", None, "gpt-live-1"),
            # Refused before; a talk never leaves OpenAI for a gateway's voice.
            ("gpt-live-1", {"model": "cascade-en"}, "gpt-live-1"),
            ("cascade-de", {"model": "cascade-en"}, "cascade-en"),
        ],
    )
    def test_a_talk_that_srw_makes_itself_has_the_voices_version(
        self, line, engine, speaks
    ):
        live = {"engine": engine} if engine else {}
        voice = build_live_voice("voice", {"live": live})
        assert talk_model(line, voice, from_page=True) == speaks

    def test_a_gateway_voice_is_sent_no_eagerness(self):
        engine = {"model": "cascade-en", "speech_eagerness": "low"}
        assert (
            "speech_eagerness" not in self._body("cascade-de", engine=engine)["accept"]
        )

    def test_without_an_engine_the_line_speaks(self):
        voice = build_live_voice("voice", {"live": {"voice": "ballad"}})
        assert (talk_model("cascade-de", voice), voice.voice) == (
            "cascade-de",
            "ballad",
        )

    def test_an_engine_without_a_voices_name_does_not_take_the_entrys(self):
        """The entry's name belongs to the line's model, not to this one."""
        live = {"voice": "ballad", "engine": {"model": "cascade-en"}}
        assert build_live_voice("voice", {"live": live}).voice_named is False


class TestTheDefaultGreeting:
    def test_it_says_that_an_ai_speaks(self):
        voice = build_live_voice("voice", {"live": {}})
        assert voice.greeting == ""
        assert greeting_instruction("", None) == DEFAULT_GREETING_INSTRUCTION
        assert "you are an AI assistant" in DEFAULT_GREETING_INSTRUCTION
        blank = build_live_voice("voice", {"live": {"greeting": " "}})
        assert blank.greeting == ""

    def test_an_experts_own_greeting_stays(self):
        voice = build_live_voice("voice", {"live": {"greeting": "Workshop, hello."}})
        assert voice.greeting == "Workshop, hello."
        assert DEFAULT_GREETING_INSTRUCTION not in greeting_instruction(
            voice.greeting, None
        )
