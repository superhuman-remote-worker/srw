"""The talking model of a voice asked in writing; browser_live_talk.md §4.11 step 3.

A test in text and the command line (``scripts/voice_cascade_eval.py``) ask it
here. The request is the one of a talk, made and sent by the same service
(``VoiceLLM``): the engine's rules, the tool, the voice's settings, the notes'
role, its time and its second try. What a sentence meets is a talk right after
the greeting; recognition, voice and times are no part of it.
"""

from __future__ import annotations

import asyncio
import json
import uuid
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass, field, replace

from pipecat.adapters.schemas.function_schema import FunctionSchema
from pipecat.adapters.schemas.tools_schema import ToolsSchema
from pipecat.processors.aggregators.llm_context import LLMContext

from voice_gateway.engines.cascade.engine import quiet_pipecat
from voice_gateway.engines.cascade.failures import EMPTY, StageFailure
from voice_gateway.engines.cascade.holding import forgotten_request
from voice_gateway.engines.cascade.prompt import (
    DELEGATE_TOOL,
    delegate_schema,
    exact_words,
    note,
    system_prompt,
)
from voice_gateway.engines.cascade.services import VoiceLLM, _llm_failure, strip_markup
from voice_gateway.engines.cascade.settings import CascadeSettings, LlmSettings
from voice_gateway.engines.cascade.timings import Timings
from voice_gateway.judge import Reply

#: The longest a server may read the fixed part.
READ_SECS = 60.0


@dataclass
class Use:
    """What the talking model was asked for, as far as its server says."""

    requests: int = 0
    prompt_tokens: int = 0
    completion_tokens: int = 0

    def add(self, usage) -> None:
        self.prompt_tokens += usage.prompt_tokens or 0
        self.completion_tokens += usage.completion_tokens or 0


@dataclass(frozen=True)
class Answered(Reply):
    """A reply with the call that belongs to it, for ``WrittenTalk.relay``."""

    call: dict | None = field(default=None, repr=False)
    #: It used up its tokens without a word or a call.
    ran_out: bool = False


async def _nothing(*_) -> None:
    return None


class _Writer(VoiceLLM):
    """A talk's service outside a pipeline: one reply as a whole."""

    def __init__(self, settings: LlmSettings, *, system: str):
        super().__init__(
            settings,
            system=system,
            timings=Timings(),
            prepare=lambda context: True,
            on_reply=_nothing,
            on_failure=self._remember,
        )
        # As in a talk: Pipecat then adds its note about tools that go on.
        self.register_function(DELEGATE_TOOL, _nothing, cancel_on_interruption=False)
        self._compose_system_instruction()
        self.tools = ToolsSchema(standard_tools=[FunctionSchema(**delegate_schema())])
        self.use = Use()
        self._usage = None
        self._failure: StageFailure | None = None

    async def _remember(self, failure: StageFailure) -> None:
        self._failure = failure

    def _counted(self, asked: int, usage) -> None:
        self._usage = usage or self._usage
        super()._counted(asked, usage)

    @asynccontextmanager
    async def _request(self):
        self.use.requests += 1
        self._usage, self._answered = None, False
        try:
            yield
        finally:
            if self._usage is not None:
                self.use.add(self._usage)

    async def read(self) -> None:
        """Let the server read the fixed part; a key it refuses is told now."""
        async with self._request():
            await self.prewarm(LLMContext(tools=self.tools))
        if self._failure is not None:
            raise self._failure

    async def reply(self, messages: list[dict]) -> Answered:
        said, calls, finish = "", {}, None
        async with self._request():
            try:
                context = LLMContext(messages=messages, tools=self.tools)
                async for chunk in await self.get_chat_completions(context):
                    for choice in chunk.choices[:1]:
                        finish = choice.finish_reason or finish
                        said += choice.delta.content or ""
                        for part in choice.delta.tool_calls or ():
                            _add(calls, part)
            except Exception as exc:  # noqa: BLE001 - its text may repeat a key
                raise _llm_failure(exc, self._answered) from None
        if finish is None and not said and not calls:
            raise StageFailure("llm", EMPTY)
        said = "".join(strip_markup(said)).strip()
        call = next(
            (c for c in calls.values() if c["function"]["name"] == DELEGATE_TOOL), None
        )
        return Answered(
            said=said,
            request=None if call is None else _request(call),
            call=call,
            ran_out=finish == "length" and not (said or calls),
        )


class WrittenTalk:
    """One voice with its instructions. Every ``ask`` starts from the greeting
    again, so one of these serves a whole test."""

    def __init__(self, settings: CascadeSettings, *, instructions: str, greeting=""):
        """``greeting``: a talk's greeting instruction. Exact words stand in the
        conversation as they are, for another one the model greets once."""
        quiet_pipecat()
        self.settings = settings
        self._greeting = greeting
        self._opening: list[dict] = []
        self._llm = _Writer(
            settings.llm,
            system=system_prompt(
                instructions,
                settings.language,
                settings.prompt,
                checking=settings.checking_phrases,
                person=settings.person_phrases,
            ),
        )

    @property
    def use(self) -> Use:
        return self._llm.use

    async def open(self, longest: float = READ_SECS) -> None:
        """What a talk does before the caller's first words: the server reads
        the fixed part (which may take longer than an answer may), and the
        voice greets."""
        if self.settings.llm.prewarm:
            with suppress(TimeoutError):  # the first answer tells
                async with asyncio.timeout(longest):
                    await self._llm.read()
        if not self._greeting.strip():
            return
        words = exact_words(self._greeting)
        if words is None:
            content = note("instructions", self._greeting)
            self._opening = [{"role": "developer", "content": content}]
            words = (await self._llm.reply(self._opening)).said
        self._opening = [*self._opening, {"role": "assistant", "content": words}]

    async def aclose(self) -> None:
        await self._llm.close()

    async def ask(self, turns: list[dict]) -> Answered:
        """What the voice makes of these turns after its greeting. A handover the
        model forgot is made for it, as in a talk."""
        messages = [*self._opening, *turns]
        reply = await self._llm.reply(messages)
        if reply.ran_out:  # what a talk counts as a failed turn
            raise StageFailure("llm", EMPTY)
        if reply.request is not None:
            return reply
        request = forgotten_request(reply.said, messages, self.settings)
        if request is None:
            return reply
        return replace(reply, request=request, repaired=True, call=_call(request))

    async def relay(self, turns: list[dict], reply: Answered, answer: str) -> str:
        """What the caller is told once the request came back with ``answer``:
        the call's result in place, as Pipecat writes it when the answer comes
        before anything else. The engine says its filler for a voice that said
        nothing with the call, and Pipecat keeps the call on its own."""
        said = reply.said or self.settings.filler
        turns = [
            *turns,
            *([{"role": "assistant", "content": said}] if said else []),
            {"role": "assistant", "tool_calls": [reply.call]},
            {
                "role": "tool",
                "tool_call_id": reply.call["id"],
                "content": json.dumps(answer, ensure_ascii=False),
            },
        ]
        return (await self._llm.reply([*self._opening, *turns])).said


def _add(calls: dict, part) -> None:
    """One piece of a tool call into what came before it."""
    call = calls.setdefault(
        part.index,
        {"id": "", "type": "function", "function": {"name": "", "arguments": ""}},
    )
    call["id"] = part.id or call["id"]
    if part.function is not None:
        call["function"]["name"] += part.function.name or ""
        call["function"]["arguments"] += part.function.arguments or ""


def _call(request: str) -> dict:
    """The call the model should have made (its number in the form of a talk's)."""
    arguments = json.dumps({"request": request}, ensure_ascii=False)
    return {
        "id": uuid.uuid4().hex[:9],
        "type": "function",
        "function": {"name": DELEGATE_TOOL, "arguments": arguments},
    }


def _request(call: dict) -> str:
    arguments = call["function"]["arguments"]
    try:
        return str(json.loads(arguments).get("request", ""))
    except (ValueError, AttributeError):
        return arguments
