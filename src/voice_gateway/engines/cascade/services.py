"""The three OpenAI-compatible stages as Pipecat services; knowledge-base/knowledge/features/local_voice_gateway.md §4.3.

- ``TranscriptionSTT``: one request in the stage's format per stretch of
  caller speech (Pipecat segments it by VAD), JSON response.
- ``VoiceLLM``: Pipecat's OpenAI chat service with the profile's
  ``extra_body`` (e.g. thinking off) and note-role mapping.
- ``SpeechTTS``: one streamed request per sentence in the stage's format
  (``formats.speech_request``), PCM or WAV at any rate, resampled to 16 kHz.
  ``SpokenTextAggregator`` cuts the reply into those sentences; a long first
  sentence starts at a clause.
  Short texts that recur (the filler, the greeting, the holding phrases the
  rules prescribe) are kept in ``PHRASES``, in memory, and replayed at once.

Nothing here logs what was said; errors carry status codes only.
"""

from __future__ import annotations

import asyncio
import hmac
import json
import logging
import re
import secrets
import struct
import time
import uuid
from collections import OrderedDict
from collections.abc import (
    AsyncGenerator,
    AsyncIterator,
    Awaitable,
    Callable,
    Collection,
)
from contextlib import aclosing
from dataclasses import dataclass, field, fields

import aiohttp
import openai
from pipecat.audio.utils import create_stream_resampler
from pipecat.frames.frames import (
    Frame,
    FunctionCallFromLLM,
    LLMFullResponseEndFrame,
    LLMFullResponseStartFrame,
    TranscriptionFrame,
    TTSAudioRawFrame,
    TTSSpeakFrame,
    TTSStoppedFrame,
    TTSTextFrame,
)
from pipecat.processors.aggregators import async_tool_messages
from pipecat.processors.frame_processor import FrameDirection
from pipecat.services.openai.llm import OpenAILLMService
from pipecat.services.settings import STTSettings, TTSSettings
from pipecat.services.stt_service import SegmentedSTTService
from pipecat.services.tts_service import TTSService
from pipecat.utils.text.base_text_aggregator import Aggregation, AggregationType
from pipecat.utils.text.simple_text_aggregator import (
    SimpleTextAggregator,
    _LookaheadState,
)
from pipecat.utils.time import time_now_iso8601

from voice_gateway.engines.cascade.clauses import clause_end
from voice_gateway.engines.cascade.failures import (
    CUT_OFF,
    EMPTY,
    ERROR,
    ERROR_BYTES,
    NO_ANSWER,
    NOT_AUDIO,
    NOT_REACHED,
    UNREADABLE,
    StageFailure,
    codes,
    is_permanent,
    is_text,
    refused,
)
from voice_gateway.engines.cascade.formats import (
    chat_params,
    left_out,
    speech_request,
    transcription_request,
)
from voice_gateway.engines.cascade.prompt import (
    DELEGATE_TOOL,
    HANDED_ON,
    delegate_schema,
)
from voice_gateway.engines.cascade.settings import (
    LlmSettings,
    Stage,
    SttSettings,
    TtsSettings,
    answer_tokens,
)
from voice_gateway.engines.cascade.timings import Timings
from voice_gateway.engines.cascade.transport import MS_PER_CHAR, heard_prefix
from voice_gateway.engines.cascade.window import Window, characters
from voice_gateway.interfaces import SAMPLE_RATE

# Settings and statuses only, like the rest of the gateway.
logger = logging.getLogger(__name__)

#: Whisper's best-known German inventions on silence and noise. A stretch
#: that transcribes to exactly one of these was not speech.
WHISPER_PHANTOMS = frozenset(
    {
        "untertitel im auftrag des zdf, 2017",
        "untertitel im auftrag des zdf, 2018",
        "untertitel im auftrag des zdf, 2020",
        "untertitel im auftrag des zdf für funk, 2017",
        "untertitel der amara.org-community",
        "untertitelung aufgrund der amara.org-community",
        "untertitelung des zdf, 2020",
        "vielen dank fürs zuschauen",
        "vielen dank für's zuschauen",
        "bis zum nächsten mal",
        "copyright wdr 2021",
    }
)


#: For the requests of the recognition and the voice.
HTTP_TIMEOUT = aiohttp.ClientTimeout(total=60, sock_connect=5, sock_read=20)
#: Models whose missing settings the log already named.
_named: set[tuple[str, str]] = set()


def _told(stage: Stage) -> Stage:
    """The stage; the log names, once, what its model is not sent."""
    for name in left_out(stage):
        if (stage.model, name) not in _named:
            _named.add((stage.model, name))
            logger.warning("%s takes no %s: not sent", stage.model, name)
    return stage


async def _refused(stage: str, response: aiohttp.ClientResponse) -> StageFailure:
    """The failure of an error answer; its text is read for a code only, and
    the status counts without it."""
    body = b""
    try:
        async with asyncio.timeout(1):
            async for piece in response.content.iter_chunked(ERROR_BYTES):
                body += piece
                if len(body) >= ERROR_BYTES:
                    break
    except (aiohttp.ClientError, OSError):
        pass
    return refused(stage, response.status, body)


def _lost(stage: str, exc: Exception, answered: bool) -> StageFailure:
    """The failure of a request whose connection or time ran out."""
    kind = CUT_OFF if answered else NOT_REACHED
    if isinstance(exc, TimeoutError):
        kind = NO_ANSWER
    return StageFailure(stage, kind, cause=exc)


class TranscriptionSTT(SegmentedSTTService):
    """One request per stretch of speech, in the stage's format (``api``)."""

    def __init__(
        self,
        settings: SttSettings,
        *,
        language: str,
        http: aiohttp.ClientSession,
        timings: Timings,
        on_failure: Callable[[StageFailure], Awaitable[None]],
        on_answer: Callable[[str], None],
        on_silence: Callable[[], Awaitable[None]],
        **kwargs,
    ):
        super().__init__(
            sample_rate=SAMPLE_RATE,
            ttfs_p99_latency=1.5,
            settings=STTSettings(model=settings.model, language=None),
            **kwargs,
        )
        self._stage = _told(settings)
        self._language = language
        self._http = http
        self._timings = timings
        self._on_failure = on_failure
        self._on_answer = on_answer
        self._on_silence = on_silence

    async def run_stt(self, audio: bytes) -> AsyncGenerator[Frame | None, None]:
        started = time.monotonic()
        try:
            text = await self._transcribed(audio)
        except StageFailure as failure:
            await self._on_failure(failure)
            return
        self._on_answer("stt")
        self._timings.stt((time.monotonic() - started) * 1000)
        text = cut_loop(" ".join(text.split()))
        if not text or text.lower().rstrip(".!") in WHISPER_PHANTOMS:
            await self._on_silence()
            return
        yield TranscriptionFrame(text, "", time_now_iso8601())

    async def _transcribed(self, audio: bytes) -> str:
        """What was said, "" for no speech; ``StageFailure`` if the server
        did not say."""
        request = transcription_request(self._stage, language=self._language)
        form = aiohttp.FormData()
        form.add_field("file", audio, filename="speech.wav", content_type="audio/wav")
        for name, value in request.form:
            form.add_field(name, value)
        answered = False
        try:
            async with (
                asyncio.timeout(self._stage.timeout_secs),
                self._http.post(
                    request.url,
                    data=form,
                    headers=request.headers,
                    allow_redirects=request.redirects,
                ) as response,
            ):
                answered = True
                if response.status != 200:
                    raise await _refused("stt", response)
                body = await response.json(content_type=None)
        except (aiohttp.ClientError, TimeoutError, OSError) as exc:
            raise _lost("stt", exc, answered) from None
        except ValueError as exc:
            raise StageFailure("stt", UNREADABLE, cause=exc) from None
        if not isinstance(body, dict) or "text" not in body:
            raise StageFailure("stt", UNREADABLE)
        return str(body["text"] or "")


#: Digits and number words. A phone number or a postcode says "fünf fünf
#: fünf", so a phrase of only these counts as a loop from this many repeats.
NUMBER_LOOP = 6
_NUMBER_WORDS = frozenset(
    "null eins ein zwei zwo drei vier fünf sechs sieben acht neun "
    "zero oh one two three four five six seven eight nine".split()
)


def _number(word: str) -> bool:
    return word.isdigit() or word in _NUMBER_WORDS


def cut_loop(text: str, longest: int = 6) -> str:
    """Whisper sometimes repeats a word or phrase until the segment ends
    ("das das das …"); keep the text up to the first repeat of a phrase
    said three times in a row (digits and number words: ``NUMBER_LOOP``
    times, the test set's phone numbers lost their "fünf fünf fünf")."""
    words = text.split()
    key = [w.lower().strip(",.!?;:") for w in words]
    for start in range(len(words)):
        for size in range(1, longest + 1):
            phrase = key[start : start + size]
            times = NUMBER_LOOP if all(map(_number, phrase)) else 3
            if start + times * size > len(words):
                continue
            if all(
                key[start + n * size : start + (n + 1) * size] == phrase
                for n in range(1, times)
            ):
                return " ".join(words[: start + size])
    return text


#: Gemma 4's special-token markup ("<|channel>thought<channel|>"), which now
#: and then lands in the content although thinking is off; spoken, it would
#: read "channel thought". A thought marker takes the word after it along.
_MARKUP = re.compile(r"<\|[a-z_]+>(?:thought)?|<[a-z_]+\|>")
_MARKUP_START = re.compile(r"<\|?[a-z_]*\|?$")


def strip_markup(text: str) -> tuple[str, str]:
    """``text`` without special-token markup, and a tail held back because
    it may be the start of a marker the next chunk completes."""
    text = _MARKUP.sub("", text)
    held = _MARKUP_START.search(text)
    if held is None:
        return text, ""
    return text[: held.start()], text[held.start() :]


#: Markup written since the reply's last speakable text after which the
#: reply counts as a loop and is cut off (Gemma 4 sometimes repeats empty
#: thought markers up to ``max_tokens`` when it would rather think, which
#: keeps the LLM busy for seconds and the caller in silence).
MARKUP_LOOP_CHARS = 200


class _MarkupLoop(Exception):
    """A reply that only repeats special-token markup."""


#: Pauses before the talking model is asked again, and the statuses after
#: which it is. The client would do the same, but also for a spent balance,
#: and a request out of time would not tell the status any more.
_RETRY_SECS = (0.5, 1.0)
_TRY_AGAIN = frozenset({408, 409, 429, *range(500, 600)})


def _llm_failure(exc: Exception, answered: bool) -> StageFailure:
    """What the client raised, without its text."""
    if isinstance(exc, StageFailure):
        return exc
    if isinstance(exc, openai.APIStatusError):
        return refused("llm", exc.status_code, exc.body)
    if isinstance(exc, TimeoutError | openai.APITimeoutError):
        return StageFailure("llm", NO_ANSWER, cause=exc)
    if isinstance(exc, openai.APIConnectionError):
        return StageFailure("llm", CUT_OFF if answered else NOT_REACHED, cause=exc)
    if isinstance(exc, openai.APIError):  # an error inside the stream
        return StageFailure(
            "llm",
            ERROR,
            permanent=is_permanent(exc.body),
            cause=exc,
            codes=codes(exc.body),
        )
    if isinstance(exc, ValueError):
        return StageFailure("llm", UNREADABLE, cause=exc)
    return StageFailure("llm", CUT_OFF if answered else NOT_REACHED, cause=exc)


class VoiceLLM(OpenAILLMService):
    """Streaming chat completions with the delegate tool, thinking off.

    ``prepare`` sees the context before each request; returning False skips
    the request (the engine's bookkeeping, see ``engine.CascadeEngine``).
    ``on_reply(spoke, called)`` hears how each request that ran to its end
    went (not one an interruption cancelled), ``on_failure`` how one failed.

    Whatever goes wrong ends here: Pipecat would log the provider's own text
    and, for some statuses, stop using the server for the rest of the call."""

    def __init__(
        self,
        settings: LlmSettings,
        *,
        system: str,
        timings: Timings,
        prepare: Callable[[object], bool],
        on_reply: Callable[[bool, bool], Awaitable[None]],
        on_failure: Callable[[StageFailure], Awaitable[None]],
        forgotten: Callable[[str], str | None] = lambda said: None,
        **kwargs,
    ):
        super().__init__(
            api_key=settings.api_key or "none",
            base_url=settings.base_url,
            settings=OpenAILLMService.Settings(
                model=settings.model,
                system_instruction=system,
            ),
            **kwargs,
        )
        self._client.max_retries = 0  # ``get_chat_completions`` asks again
        self._stage = _told(settings)
        self._timings = timings
        self._prepare = prepare
        self._on_reply = on_reply
        #: The request a reply without a call should have handed on.
        self._forgotten = forgotten
        self._on_failure = on_failure
        #: Of the response in flight: whether its server answered, whether a
        #: chunk held a choice, and why it finished.
        self._answered = False
        self._chosen = False
        self._finish: str | None = None
        #: Whether the last reply used up its tokens without a word or a call.
        self.ran_out = False
        self._first_token = False
        #: Whether the response in flight said anything before a tool call,
        #: and what.
        self.spoke = False
        self.said = ""
        #: Whether the response in flight called a tool.
        self.called = False
        #: Whether a request is in flight.
        self.generating = False
        #: Requests sent so far; one runs at a time, so a finished one is
        #: the latest.
        self.started = 0
        self._held = ""
        self._markup = 0
        window = settings.context_window
        self._window = window and Window(window, answer_tokens(settings))
        #: Characters of the last request, to be set against its tokens.
        self._asked = 0

    async def close(self) -> None:
        """Its connections, and with them the key in their headers."""
        await self._client.close()

    def shorten(self, context, open_calls: Collection[str]) -> int:
        """Leave out the oldest turns of a talk that outgrows the model's
        window; how many messages went."""
        if not self._window:
            return 0
        self._compose_system_instruction()
        fixed = characters(self._settings.system_instruction) + characters(
            delegate_schema()
        )
        before = context.messages
        messages = self._window.cut(before, fixed, open_calls)
        if messages is None:
            return 0
        context.set_messages(messages)
        return len(before) - len(messages)

    async def prewarm(self, context) -> None:
        """One 1-token completion over the call's fixed prefix; the server's
        prompt cache then holds it for the first real turn."""
        self._compose_system_instruction()
        params = self.get_llm_adapter().get_llm_invocation_params(
            context,
            system_instruction=self._settings.system_instruction,
            convert_developer_to_user=not self.supports_developer_role,
        )
        params = self.build_chat_completion_params(params)
        asked = self._asked
        params.pop("stream_options", None)
        params.update({"stream": False, self._stage.max_tokens_field: 1})
        try:
            answer = await self._client.chat.completions.create(**params)
            self._counted(asked, answer.usage)
        except Exception as exc:  # noqa: BLE001 - a cold cache only costs latency
            failure = _llm_failure(exc, False)
            # A refused key: no use to wait for the caller's first words. What
            # was wrong with this one request may be its one token or that it
            # is no stream, so it says nothing about a turn.
            if failure.permanent and failure.status not in (400, 422):
                await self._on_failure(failure)

    def build_chat_completion_params(self, params_from_context) -> dict:
        params = super().build_chat_completion_params(params_from_context)
        params["messages"] = note_messages(params["messages"], self._stage.note_role)
        self._asked = characters(params["messages"]) + characters(params.get("tools"))
        return chat_params(self._stage, params)

    def _counted(self, asked: int, usage) -> None:
        if self._window and usage is not None:
            self._window.counted(asked, usage.prompt_tokens)

    async def _process_context(self, context):
        self.spoke, self.said = False, ""
        self.called = False
        self._first_token = False
        self._held = ""  # a lone "<" at a reply's end is no speech either
        self._markup = 0
        self._answered = self._chosen = False
        self._finish = None
        if not self._prepare(context):
            return
        self.generating = True
        self.started += 1
        self._timings.llm_started()
        failure = None
        try:
            await super()._process_context(context)
            if not self._chosen:
                failure = StageFailure("llm", EMPTY)
        except _MarkupLoop:
            pass  # what was speakable went out already
        except Exception as exc:  # noqa: BLE001 - see the class
            failure = _llm_failure(exc, self._answered)
        finally:
            self.generating = False
        if failure is not None:
            await self._on_failure(failure)
            return
        if not self.called and (request := self._forgotten(self.said)):
            await self._call_for_the_model(context, request)
        self.ran_out = self._finish == "length" and not (self.spoke or self.called)
        await self._on_reply(self.spoke, self.called)

    async def _call_for_the_model(self, context, request: str) -> None:
        """The call its reply lacks, at the place where the model's would come:
        from here on nothing tells the two apart."""
        # Nine letters and digits: the form Mistral's models insist on.
        call = FunctionCallFromLLM(
            context=context,
            tool_call_id=uuid.uuid4().hex[:9],
            function_name=DELEGATE_TOOL,
            arguments={"request": request},
        )
        await self.run_function_calls([call])

    async def get_chat_completions(self, context):
        """The reply's chunks, each within the stage's time. A server that is
        busy or fails before its answer is asked again while there is time."""
        clock = asyncio.get_running_loop().time
        deadline = clock() + self._stage.timeout_secs
        waits, failure = list(_RETRY_SECS), None
        while True:
            try:
                async with asyncio.timeout_at(deadline):
                    stream = await super().get_chat_completions(context)
                break
            except (openai.APIError, TimeoutError) as exc:
                late = failure is not None and isinstance(exc, TimeoutError)
                failure = failure if late else _llm_failure(exc, False)
                again = failure.status is None or failure.status in _TRY_AGAIN
                if late or failure.permanent or not again or not waits:
                    raise failure from None
                if clock() + waits[0] >= deadline:
                    raise failure from None
                await asyncio.sleep(waits.pop(0))
        self._answered = True
        return self._in_time(stream, deadline)

    async def _in_time(self, stream, deadline: float):
        chunks = aiter(stream)
        try:
            while True:
                async with asyncio.timeout_at(deadline):
                    chunk = await anext(chunks, None)
                if chunk is None:
                    return
                deadline = asyncio.get_running_loop().time() + self._stage.timeout_secs
                self._counted(self._asked, chunk.usage)
                if chunk.choices:
                    self._chosen = True
                    self._finish = chunk.choices[0].finish_reason or self._finish
                yield chunk
        finally:
            await chunks.aclose()
            await stream.close()

    def _token(self):
        if not self._first_token:
            self._first_token = True
            self._timings.llm_first_token()

    async def _push_llm_text(self, text: str):
        self._token()
        raw = self._held + text
        text, self._held = strip_markup(raw)
        self._markup += len(raw) - len(text) - len(self._held)
        if text.strip():
            self._markup = 0
        elif self._markup > MARKUP_LOOP_CHARS:
            raise _MarkupLoop
        if not text:
            return
        if text.strip():
            self.spoke = True
        self.said += text
        await super()._push_llm_text(text)

    async def run_function_calls(self, function_calls):
        self._token()
        self.called = self.called or bool(function_calls)
        await super().run_function_calls(function_calls)


def note_messages(messages: list, role: str) -> list:
    """Map "developer" notes (Pipecat's and ours) to the profile's note role
    and merge user messages that would end up next to each other; the system
    prompt at the front is never touched, so its cached prefix holds.

    What the voice said with a tool call (its holding sentence, or the
    filler in its place) and the call become one assistant message, the
    shape chat models are trained on. Pipecat keeps them as two; Gemma 4
    then loops on empty thought markers, or repeats the holding sentence
    without calling the tool, when the caller speaks while the call runs.
    Not once the call's result is in place: Gemma 4's template puts a
    message's text after its tool responses and closes the turn, and the
    LLM then reasoned before relaying the answer (8 of 10, 2.3-5.2 s, once
    past ``max_tokens`` with nothing said; owner's call 2026-10-23). Two
    messages it continues its own turn after the response (0 of 10), and
    they stay two for the rest of the call, so the cached prefix holds.
    A call still running says it was handed on and that an addition goes
    out as a new call (``prompt.HANDED_ON``)."""
    out: list = []
    for index, message in enumerate(messages):
        if message.get("role") == "developer" and role != "developer":
            message = {**message, "role": role}
        message = _handed_on(message)
        previous = out[-1] if out else None
        if (
            previous is not None
            and message.get("role") == "assistant"
            and message.get("tool_calls")
            and not message.get("content")
            and previous.get("role") == "assistant"
            and not previous.get("tool_calls")
            and isinstance(previous.get("content"), str)
            and previous["content"].strip()
            and not _answered(messages, index)
        ):
            out[-1] = {**message, "content": previous["content"]}
            continue
        if (
            index > 0
            and previous is not None
            and len(out) > 1
            and message.get("role") == "user"
            and previous.get("role") == "user"
            and isinstance(message.get("content"), str)
            and isinstance(previous.get("content"), str)
        ):
            out[-1] = {
                **previous,
                "content": previous["content"] + "\n\n" + message["content"],
            }
            continue
        out.append(message)
    return out


def _answered(messages: list, index: int) -> bool:
    """Whether the call at ``index`` has its result in place of Pipecat's
    placeholder (a result deferred to a note leaves the placeholder)."""
    for message in messages[index + 1 :]:
        if message.get("role") != "tool":
            return False
        content = message.get("content")
        payload = (
            async_tool_messages.parse_message(message)
            if isinstance(content, str)
            else None
        )
        if payload is None or payload.kind != "started":
            return True
    return False


def _handed_on(message: dict) -> dict:
    """Pipecat's placeholder of a running async call, with SRW's wording."""
    content = message.get("content")
    if message.get("role") != "tool" or not isinstance(content, str):
        return message
    payload = async_tool_messages.parse_message(message)
    if payload is None or payload.kind != "started":
        return message
    body = json.loads(content)
    body["description"] = HANDED_ON
    return {**message, "content": json.dumps(body)}


class _WavStream:
    """Incremental RIFF/WAVE parser: header first, then PCM16 samples."""

    def __init__(self):
        self._buffer = b""
        self.rate: int | None = None
        self._in_data = False

    def feed(self, chunk: bytes) -> bytes:
        if self._in_data:
            return chunk
        self._buffer += chunk
        buf = self._buffer
        if len(buf) < 12:
            return b""
        if buf[:4] != b"RIFF" or buf[8:12] != b"WAVE":
            raise ValueError("not a WAV stream")
        at = 12
        while len(buf) >= at + 8:
            chunk_id, size = (
                buf[at : at + 4],
                struct.unpack("<I", buf[at + 4 : at + 8])[0],
            )
            if chunk_id == b"data":
                self._in_data = True
                self._buffer = b""
                return buf[at + 8 :]
            if len(buf) < at + 8 + size:
                return b""
            if chunk_id == b"fmt ":
                fmt, channels, rate = struct.unpack("<HHI", buf[at + 8 : at + 16])
                bits = struct.unpack("<H", buf[at + 22 : at + 24])[0]
                if fmt not in {1, 0xFFFE} or channels != 1 or bits != 16:
                    raise ValueError("TTS WAV must be mono 16-bit PCM")
                self.rate = rate
            at += 8 + size + (size & 1)
        return b""


#: A number before a period: in German mostly an ordinal ("am 12. März"),
#: which Pipecat's sentence splitter takes for a sentence end.
_NUMBER_END = re.compile(r"(?:^|\s)\d{1,4}$")
#: Stands in for that period while the splitter looks (it is no sentence
#: punctuation); the text goes out with the period back.
_ORDINAL_DOT = "\u2024"


def _spoken(aggregation: Aggregation) -> Aggregation:
    return Aggregation(
        text=aggregation.text.replace(_ORDINAL_DOT, "."), type=aggregation.type
    )


class SpokenTextAggregator(SimpleTextAggregator):
    """Pipecat's sentence aggregator for a German phone voice.

    - A number's period ("am 12. März", "Zimmer 12.") does not end a
      sentence; a reply that ends there still goes out at its end.
    - The first piece of a reply may end at a clause (``clauses.clause_end``)
      once ``clause_chars`` are written, so a long sentence starts sooner.
    """

    def __init__(self, *, clause_chars: int, **kwargs):
        super().__init__(aggregation_type=AggregationType.SENTENCE, **kwargs)
        self._clause_chars = clause_chars
        self._piece_out = False

    async def aggregate(self, text: str) -> AsyncIterator[Aggregation]:
        for char in text:
            if char == "." and _NUMBER_END.search(self._text):
                char = _ORDINAL_DOT
            self._text += char
            result = await self._check_sentence_with_lookahead(char)
            if result is None and not self._piece_out:
                result = self._clause()
            if result is not None:
                self._piece_out = True
                yield _spoken(result)

    def _clause(self) -> Aggregation | None:
        if self._lookahead_state != _LookaheadState.IDLE:
            return None  # a sentence end is still being decided
        end = clause_end(self._text, self._clause_chars)
        if end is None:
            return None
        piece, self._text = self._text[:end], self._text[end:].lstrip(" ")
        return Aggregation(text=piece.strip(" "), type=AggregationType.SENTENCE)

    async def flush(self) -> Aggregation | None:
        self._piece_out = False
        result = await super().flush()
        return None if result is None else _spoken(result)

    async def handle_interruption(self):
        self._piece_out = False
        await super().handle_interruption()

    async def reset(self):
        self._piece_out = False
        await super().reset()


#: Lets two keys be told apart in this process and says nothing outside it.
_FINGERPRINT_KEY = secrets.token_bytes(32)


def voice_identity(stage: TtsSettings, voice: str, language: str) -> str:
    """Everything that decides how a text sounds: the whole stage, so that no
    setting is forgotten, with the voice this call uses. Of the API key it
    holds a fingerprint (another account may have another voice behind the
    same name)."""
    parts = {f.name: getattr(stage, f.name) for f in fields(stage)}
    key = (parts.pop("api_key") or "").encode()
    parts |= {
        "key": hmac.digest(_FINGERPRINT_KEY, key, "sha256").hex(),
        "voice": voice,
        "language": language,
    }
    return json.dumps(parts, sort_keys=True, default=repr)


class PhraseCache:
    """Synthesised audio of short texts, shared by the process's calls.

    A TTS that answers only once a request is synthesised (Qwen3-TTS on
    llama.cpp takes about a second for "Einen Moment, ich schaue nach.")
    makes the caller wait for every piece; the filler, the greeting and the
    holding phrases the rules prescribe recur in every call, so the second
    time they play at once. Only sentences known beforehand are kept, in
    memory only (A5): never what the LLM said in a talk, and never the
    caller's voice.

    A key is the voice (``voice_identity``) and the text. Each voice has its
    own number of sentences, so a busy one pushes out only its own. A second
    of sound is 32 KB: about 75 KB for a sentence and 0.8 MB for all of a
    profile's own. When all voices together are over ``max_bytes``, the one
    that spoke longest ago gives up its oldest sentences first.
    """

    def __init__(
        self,
        max_per_voice: int = 64,
        max_chars: int = 80,
        max_bytes: int = 64 * 1024 * 1024,
    ):
        self.max_per_voice = max_per_voice
        self.max_chars = max_chars
        self.max_bytes = max_bytes
        #: Bytes of sound in it.
        self.size = 0
        #: Per voice its sentences; both with the last used at the end.
        self._voices: OrderedDict[str, OrderedDict[str, bytes]] = OrderedDict()

    def get(self, key: tuple[str, str] | None) -> bytes | None:
        voice, text = key or ("", "")
        sentences = self._voices.get(voice, {})
        if text not in sentences:
            return None
        self._voices.move_to_end(voice)
        sentences.move_to_end(text)
        return sentences[text]

    def put(self, key: tuple[str, str] | None, pcm: bytes) -> None:
        if key is None or not pcm or len(pcm) > self.max_bytes:
            return
        voice, text = key
        sentences = self._voices.setdefault(voice, OrderedDict())
        self._voices.move_to_end(voice)
        self.size += len(pcm) - len(sentences.pop(text, b""))
        sentences[text] = pcm
        if len(sentences) > self.max_per_voice:
            self._drop_oldest(voice)
        while self.size > self.max_bytes:
            self._drop_oldest(next(iter(self._voices)))

    def _drop_oldest(self, voice: str) -> None:
        sentences = self._voices[voice]
        _, pcm = sentences.popitem(last=False)
        self.size -= len(pcm)
        if not sentences:
            del self._voices[voice]

    def clear(self) -> None:
        self._voices.clear()
        self.size = 0


def _same(text: str) -> str:
    """The LLM's "Einen Moment, ich schaue nach.\\n" is the filler too."""
    return " ".join(text.split())


PHRASES = PhraseCache()
#: Replayed audio goes out in 100 ms frames, like a streamed answer.
_REPLAY_BYTES = SAMPLE_RATE * 2 // 10


@dataclass
class Utterance:
    """Sentences that belong together: a reply, or words said on the voice's
    own. When one gets no sound, the rest is not said either."""

    #: The sentences, for words that are said as they are.
    sentences: list[str] = field(default_factory=list)
    #: What a failure means: the unsaid sentences are due again.
    again: bool = False
    #: Nobody misses it (the filler, a holding phrase).
    spare: bool = False
    #: How many of the sentences came to the TTS, and how many had sound.
    asked: int = 0
    said: int = 0
    failed: bool = False
    #: Whether the sentence that failed had begun to sound.
    broken: bool = False
    #: Whether the server gave a whole sentence of it, and whether it gave
    #: none for one.
    served: bool = False
    silent: bool = False


#: The utterance a ``TTSSpeakFrame`` belongs to, in its metadata.
UTTERANCE = "utterance"


def speak(utterance: Utterance, *, append_to_context: bool = True) -> list[Frame]:
    """The frames that say an utterance's sentences, one TTS request each."""
    frames = []
    for sentence in utterance.sentences:
        frame = TTSSpeakFrame(sentence, append_to_context=append_to_context)
        frame.metadata[UTTERANCE] = utterance
        frames.append(frame)
    return frames


class SpeechTTS(TTSService):
    """One streamed request per sentence, in the stage's format (``api``)."""

    def __init__(
        self,
        settings: TtsSettings,
        *,
        voice: str,
        language: str,
        http: aiohttp.ClientSession,
        timings: Timings,
        phrases: set[str],
        on_failure: Callable[[StageFailure, Utterance | None], Awaitable[None]],
        on_answer: Callable[[str], None],
        **kwargs,
    ):
        # One context per sentence, so each sentence's length is known for
        # the barge-in bookkeeping (Pipecat still plays them in order).
        super().__init__(
            sample_rate=SAMPLE_RATE,
            push_start_frame=True,
            push_stop_frames=True,
            reuse_context_id_within_turn=False,
            # Never give the TTS up: after three sentences without sound
            # Pipecat would stop asking it, and an overloaded server that
            # recovers a moment later would not be heard again in this call.
            max_consecutive_zero_audio_contexts=0,
            settings=TTSSettings(model=settings.model, voice=voice, language=None),
            **kwargs,
        )
        self._text_aggregator = SpokenTextAggregator(
            clause_chars=settings.clause_chars, language=language
        )
        self._stage = _told(settings)
        self._voice = voice
        self._language = language
        self._http = http
        self._timings = timings
        self._on_failure = on_failure
        self._on_answer = on_answer
        self._utterance = Utterance()
        self._identity = voice_identity(settings, voice, language)
        #: The sentences whose sound may be kept for other calls; the engine
        #: adds the greeting when it comes.
        self._phrases = phrases
        #: Sentences this call prepared for the case that a stage fails, kept
        #: whatever the phrase cache does.
        self._prepared: dict[str, bytes] = {}
        #: Milliseconds of audio per TTS context, for "what was heard" maths.
        self.durations: dict[str, float] = {}
        #: Those whose sound broke off: how long it is does not say how long
        #: the sentence would have been.
        self._broken: set[str] = set()
        self._sentence_context: str | None = None

    def sentence_ms(self, context_id: str | None) -> float | None:
        """How long the whole sentence sounds, None while nobody knows."""
        if context_id is None or context_id in self._broken:
            return None
        return self.durations.get(context_id)

    async def _push_tts_frames(self, src_frame, *args, **kwargs):
        """One sentence's request, then its context is closed at once.

        Each sentence has its own context, and Pipecat closes only the turn's
        (an HTTP service's sentence contexts end when no audio came for
        ``stop_frame_timeout_s``, 3 s, counted from the last chunk received,
        not played). Without this a sentence shorter than 3 s was followed
        by silence until then before the next one played.
        """
        self._sentence_context = None
        await super()._push_tts_frames(src_frame, *args, **kwargs)
        context_id, self._sentence_context = self._sentence_context, None
        if context_id and self.audio_context_available(context_id):
            if self._push_stop_frames:
                await self.append_to_audio_context(
                    context_id, TTSStoppedFrame(context_id=context_id)
                )
            await self.remove_audio_context(context_id)

    async def process_frame(self, frame: Frame, direction: FrameDirection):
        """Follow which utterance is being said, and tell how it went."""
        if isinstance(frame, LLMFullResponseStartFrame):
            self._utterance = Utterance()
        if not isinstance(frame, TTSSpeakFrame):
            await super().process_frame(frame, direction)
            if isinstance(frame, LLMFullResponseEndFrame):
                await self._said(self._utterance)
            return
        reply = self._utterance
        self._utterance = frame.metadata.get(UTTERANCE) or Utterance([frame.text])
        try:
            await super().process_frame(frame, direction)
            self._utterance.asked += 1
            if self._utterance.asked == len(self._utterance.sentences):
                await self._said(self._utterance)
        finally:
            self._utterance = reply

    async def _said(self, utterance: Utterance) -> None:
        """An utterance came to its end. One sentence without sound is
        nothing (a lone dash has none), all of them are a failure."""
        if utterance.failed:
            return
        if utterance.silent and not utterance.said:
            await self._fail(StageFailure("tts", EMPTY))
        elif utterance.served:
            self._on_answer("tts")

    async def _fail(self, failure: StageFailure) -> None:
        self._utterance.failed = True
        await self._on_failure(failure, self._utterance)

    async def run_tts(
        self, text: str, context_id: str
    ) -> AsyncGenerator[Frame | None, None]:
        self._sentence_context = context_id
        utterance = self._utterance
        if utterance.failed:
            return
        self._timings.tts_requested()
        key = self._key(text)
        cached = self._prepared.get(_same(text)) or PHRASES.get(key)
        if cached is not None:
            self._timings.tts_first_audio(0)
            await self.stop_ttfb_metrics()
            for at in range(0, len(cached), _REPLAY_BYTES):
                yield TTSAudioRawFrame(
                    cached[at : at + _REPLAY_BYTES],
                    SAMPLE_RATE,
                    1,
                    context_id=context_id,
                )
            self.durations[context_id] = len(cached) / (SAMPLE_RATE * 2 / 1000)
            utterance.said += 1
            return
        started = time.monotonic()
        produced = 0
        kept = bytearray() if key is not None else None
        try:
            async with aclosing(self._sound(text)) as sound:
                async for pcm in sound:
                    if not produced:
                        self._timings.tts_first_audio(
                            (time.monotonic() - started) * 1000
                        )
                        await self.stop_ttfb_metrics()
                    produced += len(pcm)
                    if kept is not None:
                        kept += pcm
                    yield TTSAudioRawFrame(pcm, SAMPLE_RATE, 1, context_id=context_id)
            utterance.served = True
            if produced:
                utterance.said += 1
            else:
                utterance.silent = True
            # Only a whole answer (a barge-in cancels this generator first).
            if kept is not None:
                PHRASES.put(key, bytes(kept))
        except StageFailure as failure:
            utterance.broken = produced > 0
            self._broken.add(context_id)
            await self._fail(failure)
        finally:
            self.durations[context_id] = produced / (SAMPLE_RATE * 2 / 1000)

    async def _sound(self, text: str) -> AsyncGenerator[bytes, None]:
        """One sentence as the server sends it, PCM at the gateway's rate;
        ``StageFailure`` when that is not a whole answer of sound."""
        clock = asyncio.get_running_loop().time
        resampler = create_stream_resampler()
        wav = _WavStream() if self._stage.response_format == "wav" else None
        rate, carry, first = self._stage.sample_rate, b"", True
        response = None
        deadline = clock() + self._stage.timeout_secs
        try:
            async with asyncio.timeout_at(deadline):
                response = await self._request(text)
                if response.status != 200:
                    raise await _refused("tts", response)
            chunks = response.content.iter_chunked(4096)
            while True:
                async with asyncio.timeout_at(deadline):
                    chunk = await anext(chunks, None)
                if chunk is None:
                    break
                deadline = clock() + self._stage.timeout_secs
                if first and is_text(response.content_type, chunk):
                    raise StageFailure("tts", NOT_AUDIO)
                first = False
                if wav is not None:
                    chunk = wav.feed(chunk)
                    rate = wav.rate or rate
                chunk = carry + chunk
                usable = len(chunk) - len(chunk) % 2
                chunk, carry = chunk[:usable], chunk[usable:]
                if chunk and (
                    pcm := await resampler.resample(chunk, rate, SAMPLE_RATE)
                ):
                    yield pcm
            if tail := await resampler.flush():
                yield tail
        except (aiohttp.ClientError, TimeoutError, OSError) as exc:
            raise _lost("tts", exc, response is not None) from None
        except ValueError as exc:  # not the WAV that was asked for
            raise StageFailure("tts", NOT_AUDIO, cause=exc) from None
        finally:
            if response is not None:
                response.release()

    def _key(self, text: str) -> tuple[str, str] | None:
        """Where the phrase cache has this text, None if it is not kept."""
        text = _same(text)
        if (
            not self._stage.cache_phrases
            or text not in self._phrases
            or len(text) > PHRASES.max_chars
        ):
            return None
        return (self._identity, text)

    def uncached(self, texts) -> list[str]:
        """The texts the phrase cache would keep and does not have yet."""
        out = []
        for text in texts:
            key = self._key(text)
            if key is not None and PHRASES.get(key) is None:
                out.append(text)
        return out

    async def prewarm(self, texts) -> None:
        """Synthesise phrases into the cache without playing them."""
        for text in self.uncached(texts):
            if (pcm := await self._made(text)) is not None:
                PHRASES.put(self._key(text), pcm)

    def has(self, texts) -> bool:
        """Whether this call holds the sound of all these sentences itself
        (``prepare``)."""
        return all(_same(text) in self._prepared for text in texts)

    def recall(self, texts) -> bool:
        """Take the sentences the phrase cache has for this call; ``has``."""
        for text in texts:
            pcm = PHRASES.get(self._key(text))
            if pcm is not None:
                self._prepared.setdefault(_same(text), pcm)
        return self.has(texts)

    async def prepare(self, texts) -> None:
        """Synthesise sentences this call may need when its voice is gone."""
        self.recall(texts)
        for text in texts:
            if self.has([text]) or not (pcm := await self._made(text)):
                continue
            self._prepared[_same(text)] = pcm
            PHRASES.put(self._key(text), pcm)

    async def _made(self, text: str) -> bytes | None:
        """A sentence's sound, or None: a cold phrase only costs latency. A
        failure no second try can help is told at once."""
        try:
            async with aclosing(self._sound(text)) as sound:
                return b"".join([piece async for piece in sound])
        except StageFailure as failure:
            if failure.permanent:
                await self._on_failure(failure, None)
            return None

    async def append_to_audio_context(self, context_id: str, frame) -> None:
        """What a failure left unsaid does not count as said: of a sentence
        that broke off only what its sound was long enough for."""
        if isinstance(frame, TTSTextFrame) and self._utterance.failed:
            heard_ms = self.durations.get(context_id, 0)
            whole_ms = max(1, len(frame.text)) * MS_PER_CHAR
            part = heard_prefix(frame.text, heard_ms / whole_ms)
            if part:
                frame.text = f"{part} …"
            else:
                frame.append_to_context = False
        await super().append_to_audio_context(context_id, frame)

    def _request(self, text: str):
        """The streamed request for one sentence, to be entered."""
        request = speech_request(
            self._stage, voice=self._voice, language=self._language, text=text
        )
        return self._http.post(
            request.url,
            params=request.params,
            json=request.json,
            headers=request.headers,
            allow_redirects=request.redirects,
        )
