"""One request carries only so many bytes of images.

Every request sends the whole conversation, images included. A job that looked
at many pages outgrew the model server's limit for a request body while its
token count was still small, and every later request failed the same way. The
budget (``llm.max_request_image_bytes`` / ``llm.max_request_images``) leaves the
oldest images out of the request, for jobs, sessions and subagents.
"""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
from langchain_core.messages import (
    AIMessage,
    HumanMessage,
    SystemMessage,
    ToolMessage,
    message_to_dict,
)
from openai import APIConnectionError, APIStatusError

from agent.core.context import ContextConfig, ContextManager, ToolRetryManager
from agent.core.image_budget import (
    ImageBudget,
    ImageRetry,
    fit_images,
    image_totals,
    request_image_limits,
)
from shared.runtime.core.image_tokens import DEFAULT_MAX_REQUEST_IMAGE_BYTES
from shared.runtime.core.llm_retry import (
    is_dropped_connection,
    refused_over_images,
    stated_image_limit,
)
from shared.runtime.core.message_markers import is_protected_message
from tests._fake_chat_model import FakeChatModel, text_turn
from tests.test_execute_prepared_layout import _make_node, _run, _state
from tests.test_execute_prepared_layout import env as worker_env  # noqa: F401
from tests.test_session_transient_llm_retry import (
    _loop_config,
    _make_callbacks,
    _single_turn_input,
)
from tests.test_subagent_driver import explorer_entry, make_driver, make_parent

MB = 1_000_000
URL = "http://model-server:8000/v1/chat/completions"


def _image(name: str, size: int = 2 * MB) -> dict:
    head = f"data:image/png;base64,{name}-"
    return {"type": "image_url", "image_url": {"url": head + "A" * (size - len(head))}}


def _look(n: int, size: int = 2 * MB) -> list:
    """One look at a page: the call, its result, the image that follows it."""
    return [
        AIMessage(
            content="",
            tool_calls=[
                {"name": "read_file", "args": {"path": f"{n}.png"}, "id": f"c{n}"}
            ],
        ),
        ToolMessage(content=f"page {n}", tool_call_id=f"c{n}", name="read_file"),
        HumanMessage(
            content=[{"type": "text", "text": f"Image {n}"}, _image(f"p{n}", size)],
            id=f"img-{n}",
        ),
    ]


def _history(pages: int, size: int = 2 * MB) -> list:
    return [HumanMessage(content="Read the scan.")] + [
        m for n in range(pages) for m in _look(n, size)
    ]


def _pages(messages) -> list[str]:
    """Names of the pages whose image is in the request, in order."""
    return [
        block["image_url"]["url"].split(",")[1].split("-")[0]
        for m in messages
        if isinstance(m.content, list)
        for block in m.content
        if block.get("type") == "image_url"
    ]


def _dicts(messages) -> list:
    return [message_to_dict(m) for m in messages]


def _common_prefix(a, b) -> int:
    n = 0
    for x, y in zip(_dicts(a), _dicts(b)):
        if x != y:
            break
        n += 1
    return n


def _status_error(status: int, message: str) -> APIStatusError:
    body = {"error": {"message": message, "type": "invalid_request_error"}}
    return APIStatusError(
        f"Error code: {status} - {body}",
        response=httpx.Response(status, request=httpx.Request("POST", URL), json=body),
        body=body["error"],
    )


def _dropped() -> APIConnectionError:
    error = APIConnectionError(request=httpx.Request("POST", URL))
    error.__cause__ = httpx.RemoteProtocolError(
        "Server disconnected without sending a response."
    )
    return error


def _manager(**limits) -> ContextManager:
    return ContextManager(
        config=ContextConfig(
            compaction_threshold_tokens=500_000,
            summarization_threshold_tokens=500_000,
            model_max_context_tokens=1_000_000,
            **limits,
        )
    )


# ---------------------------------------------------------------------------
# The budget itself
# ---------------------------------------------------------------------------


class TestFitImages:
    def test_forty_megabytes_of_images_fit_and_the_newest_stay(self):
        messages = _history(20)
        assert image_totals(messages) == (40 * MB, 20)

        fitted, left_out = fit_images(messages, ImageBudget(25 * MB))

        size, count = image_totals(fitted)
        assert size <= 25 * MB
        assert left_out + count == 20
        assert _pages(fitted) == [f"p{n}" for n in range(left_out, 20)]
        # The history is not touched, and no message is gone.
        assert image_totals(messages) == (40 * MB, 20)
        assert len(fitted) == len(messages)

    def test_a_request_under_the_budget_is_unchanged(self):
        messages = _history(10)
        before = _dicts(messages)
        fitted, left_out = fit_images(messages, ImageBudget(25 * MB))
        assert left_out == 0
        assert all(a is b for a, b in zip(fitted, messages, strict=True))
        assert _dicts(fitted) == before

    def test_zero_is_no_limit(self):
        messages = _history(40)
        fitted, left_out = fit_images(messages, ImageBudget(0, 0))
        assert left_out == 0 and image_totals(fitted) == (80 * MB, 40)

    def test_the_newest_image_stays_even_when_it_is_over_the_budget_alone(self):
        messages = _history(3) + _look(3, 30 * MB)
        fitted, _ = fit_images(messages, ImageBudget(25 * MB, 1))
        assert _pages(fitted) == ["p3"]

    def test_the_prefix_changes_once_and_then_holds(self):
        """Several images go at once, so the prompt cache is lost at a cut and
        not on every request after it."""
        requests = [
            fit_images(_history(n), ImageBudget(25 * MB))[0] for n in range(1, 31)
        ]
        breaks = [
            n + 2
            for n, (a, b) in enumerate(zip(requests, requests[1:]))
            if _common_prefix(a, b) < len(a)
        ]
        # 12 pages fit; the 13th cuts to half, which lasts for several more.
        assert breaks[0] == 13
        assert len(breaks) <= 3
        assert min(b - a for a, b in zip(breaks, breaks[1:])) >= 6
        assert image_totals(requests[breaks[0] - 1])[0] <= 12.5 * MB

    def test_the_count_has_its_own_limit(self):
        fitted, _ = fit_images(_history(9, 1000), ImageBudget(25 * MB, 8))
        assert _pages(fitted) == ["p5", "p6", "p7", "p8"]

    def test_images_not_answered_yet_go_only_as_far_as_needed(self):
        """Eight pages asked for in one turn: the model gets as many as fit,
        not half of that."""
        batch = [
            HumanMessage(content=[{"type": "text", "text": f"n{n}"}, _image(f"p{n}")])
            for n in range(8)
        ]
        fitted, _ = fit_images(batch, ImageBudget(10 * MB))
        assert _pages(fitted) == ["p3", "p4", "p5", "p6", "p7"]

    def test_the_text_id_and_marks_of_a_message_stay(self):
        upload = HumanMessage(
            content=[{"type": "text", "text": "Is this total right?"}, _image("up")],
            id="u1",
            additional_kwargs={"mark": 1},
        )
        fitted, left_out = fit_images([upload] + _history(3), ImageBudget(5 * MB))
        assert left_out >= 1
        assert isinstance(fitted[0].content, str)
        assert fitted[0].content.startswith("Is this total right?\n[image content elid")
        assert fitted[0].id == "u1"
        assert fitted[0].additional_kwargs == {"mark": 1}

    def test_a_message_that_keeps_an_image_keeps_its_blocks(self):
        both = HumanMessage(
            content=[{"type": "text", "text": "two"}, _image("a"), _image("b")]
        )
        fitted, _ = fit_images([both], ImageBudget(3 * MB))
        assert [b["type"] for b in fitted[0].content] == ["text", "text", "image_url"]
        assert _pages(fitted) == ["b"]

    def test_protected_messages_are_never_changed(self):
        from shared.runtime.core.message_markers import PROTECTED_KEY

        block = HumanMessage(
            content=[_image("kept")], additional_kwargs={PROTECTED_KEY: "phase"}
        )
        assert is_protected_message(block)
        fitted, _ = fit_images([block] + _history(6), ImageBudget(5 * MB))
        assert fitted[0] is block

    def test_anthropic_blocks_count_their_data(self):
        block = {
            "type": "image",
            "source": {"type": "base64", "media_type": "image/png", "data": "A" * MB},
        }
        assert image_totals([HumanMessage(content=[block])]) == (MB, 1)


# ---------------------------------------------------------------------------
# Reading the refusal
# ---------------------------------------------------------------------------


class TestReadingARefusal:
    @pytest.mark.parametrize(
        ("status", "message", "about"),
        [
            (413, "Request Entity Too Large", "size"),
            (400, "Request payload size exceeds the limit: 20971520 bytes.", "size"),
            (400, "image exceeds 5 MB maximum: 6000000 bytes > 5242880 bytes", "size"),
            (400, "At most 8 image(s) may be provided in one prompt.", "count"),
            (400, "Too many images in the request.", "count"),
            (
                400,
                "messages.3: image dimensions exceed max allowed size for "
                "many-image requests: 2000 pixels",
                "count",
            ),
            # Too long in tokens: compaction, not fewer images.
            (400, "This model's maximum context length is 131072 tokens.", None),
            (413, "Request too large: Limit 6000 tokens per minute", None),
            (400, "Invalid schema for function 'read_file'", None),
            (400, "Invalid image format: only PNG and JPEG", None),
            (500, "request too large", None),
            (401, "Invalid API key", None),
        ],
    )
    def test_what_it_is_about(self, status, message, about):
        assert refused_over_images(_status_error(status, message)) == about

    def test_the_stated_limit_is_read(self):
        error = _status_error(400, "At most 8 image(s) may be provided in one prompt.")
        assert stated_image_limit(error) == 8

    def test_dropped_connections(self):
        assert is_dropped_connection(_dropped())
        assert is_dropped_connection(_status_error(502, "Bad Gateway"))
        assert not is_dropped_connection(_status_error(503, "overloaded"))
        never_made = APIConnectionError(request=httpx.Request("POST", URL))
        never_made.__cause__ = httpx.ConnectError("Connection refused")
        assert not is_dropped_connection(never_made)
        assert not is_dropped_connection(httpx.ReadTimeout("slow"))


class TestImageRetry:
    def test_once_per_call(self):
        manager = _manager()
        retry = ImageRetry(manager)
        sent = _history(10)
        error = _status_error(413, "Request Entity Too Large")
        assert retry.after(error, sent) == ImageRetry.REFUSED
        assert manager.image_budget.max_bytes == 20 * MB - 1
        assert retry.after(error, sent) is None

    def test_a_stated_number_is_kept_for_later_requests(self):
        manager = _manager()
        error = _status_error(400, "At most 8 image(s) may be provided in one prompt.")
        assert ImageRetry(manager).after(error, _history(10)) == ImageRetry.REFUSED
        assert manager.image_budget == ImageBudget(DEFAULT_MAX_REQUEST_IMAGE_BYTES, 8)

    def test_nothing_to_drop_changes_nothing(self):
        manager = _manager()
        error = _status_error(413, "Request Entity Too Large")
        assert ImageRetry(manager).after(error, _history(1)) is None
        assert ImageRetry(manager).after(error, _history(0)) is None
        assert manager.lowered_image_budget is None

    def test_a_dropped_connection_counts_from_the_second_time(self):
        manager = _manager()
        retry = ImageRetry(manager)
        assert retry.after(_dropped(), _history(10)) is None
        assert retry.after(_dropped(), _history(10)) == ImageRetry.DROPPED

    def test_an_outage_does_not_leave_a_lower_budget_behind(self):
        manager = _manager()
        retry = ImageRetry(manager)
        for _ in range(3):
            retry.after(_dropped(), _history(10))
        assert manager.lowered_image_budget is None

    def test_a_model_switch_clears_what_was_learned(self):
        manager = _manager()
        ImageRetry(manager).after(_status_error(413, "too large"), _history(10))
        assert manager.lowered_image_budget is not None
        manager.update_limits(manager.config, "gpt-4")
        assert manager.lowered_image_budget is None


# ---------------------------------------------------------------------------
# Jobs
# ---------------------------------------------------------------------------


class ScriptedLLM:
    """Records each request; raises or answers from a script."""

    def __init__(self, *script):
        self.kwargs = {"tools": []}
        self.requests = []
        self._script = list(script)

    async def ainvoke(self, prepared, **kwargs):
        self.requests.append(list(prepared))
        step = self._script.pop(0) if self._script else AIMessage(content="done")
        if isinstance(step, BaseException):
            raise step
        return step


@pytest.fixture
def job(worker_env):  # noqa: F811
    async def run(llm, messages, **limits):
        manager = _manager(**limits)
        manager.ensure_within_limits = AsyncMock(side_effect=lambda m, *a, **kw: m)
        worker_env["context"] = manager
        node = _make_node(
            worker_env, llm, retry_manager=ToolRetryManager(3, base_delay=0.0)
        )
        return await _run(node, _state(messages)), manager

    return run


@pytest.mark.asyncio
class TestJob:
    async def test_forty_megabytes_go_out_within_the_budget(self, job):
        llm = ScriptedLLM()
        history = _history(20)
        native = {"strategy": "native", "recipe": "claude"}
        result, manager = await job(llm, history, compaction=native)
        size, _ = image_totals(llm.requests[0])
        assert size <= 25 * MB
        assert _pages(llm.requests[0])[-1] == "p19"
        assert not result.get("error")
        assert image_totals(history) == (40 * MB, 20)
        # What compaction replays is the request as it was sent.
        assert image_totals(manager._last_request.messages)[0] == size

    async def test_a_request_under_the_budget_is_the_one_sent_before(
        self, job, monkeypatch
    ):
        with_budget, without = ScriptedLLM(), ScriptedLLM()
        await job(with_budget, _history(5))
        monkeypatch.setattr("agent.graph.request_within_budget", lambda cm, m: m)
        await job(without, _history(5))
        assert _dicts(with_budget.requests[0]) == _dicts(without.requests[0])

    async def test_no_limit(self, job):
        llm = ScriptedLLM()
        await job(llm, _history(20), max_request_image_bytes=0)
        assert image_totals(llm.requests[0]) == (40 * MB, 20)

    async def test_a_refusal_goes_out_once_more_with_fewer(self, job):
        llm = ScriptedLLM(_status_error(413, "Request Entity Too Large"))
        result, _ = await job(llm, _history(10))
        assert [image_totals(r)[1] for r in llm.requests] == [10, 4]
        assert _pages(llm.requests[1])[-1] == "p9"
        assert not result.get("error")

    async def test_a_refusal_by_number_goes_out_with_the_stated_number(self, job):
        message = "At most 8 image(s) may be provided in one prompt."
        llm = ScriptedLLM(_status_error(400, message))
        result, _ = await job(llm, _history(10, 1000))
        assert len(llm.requests) == 2
        assert image_totals(llm.requests[1])[1] <= 8
        assert not result.get("error")

    async def test_a_second_refusal_is_handled_as_before(self, job):
        error = _status_error(400, "Request payload size exceeds the limit: 9 bytes.")
        llm = ScriptedLLM(error, error, error)
        result, _ = await job(llm, _history(10))
        assert len(llm.requests) == 2, "one retry with fewer images, no more"
        assert result["should_stop"] is True

    async def test_the_third_try_after_two_drops_carries_fewer(self, job):
        llm = ScriptedLLM(_dropped(), _dropped())
        result, _ = await job(llm, _history(10))
        assert [image_totals(r)[1] for r in llm.requests] == [10, 10, 4]
        assert not result.get("error")

    async def test_the_ladder_does_not_get_longer(self, job):
        with_images = ScriptedLLM(*[_dropped() for _ in range(9)])
        await job(with_images, _history(10))
        without = ScriptedLLM(*[_dropped() for _ in range(9)])
        await job(without, _history(0))
        assert len(with_images.requests) == len(without.requests)


# ---------------------------------------------------------------------------
# Sessions
# ---------------------------------------------------------------------------


async def _session(llm, messages, *, config=None, **limits):
    from agent.persistent_graph import run_persistent_loop

    manager = _manager(**limits)
    manager.ensure_within_limits = AsyncMock(side_effect=lambda m, *a, **kw: m)
    on_error = AsyncMock()
    await run_persistent_loop(
        llm_with_tools=llm,
        tools=[],
        context_manager=manager,
        config=config or _loop_config(),
        system_prompt="sys",
        callbacks=_make_callbacks(
            get_user_input=_single_turn_input(), on_error=on_error
        ),
        messages=messages,
    )
    return on_error, manager


@pytest.fixture(autouse=True)
def _no_wait(monkeypatch):
    monkeypatch.setattr("agent.persistent_graph._SESSION_LLM_RETRY_BASE_DELAY", 0.0)


@pytest.mark.asyncio
class TestSession:
    async def test_forty_megabytes_go_out_within_the_budget(self):
        llm = FakeChatModel([text_turn("done")])
        history = _history(20)
        on_error, _ = await _session(llm, history)
        size, _ = image_totals(llm.calls[0])
        assert size <= 25 * MB
        assert _pages(llm.calls[0])[-1] == "p19"
        assert not on_error.called
        assert image_totals(history) == (40 * MB, 20)

    async def test_a_request_under_the_budget_is_the_one_sent_before(self, monkeypatch):
        with_budget = FakeChatModel([text_turn("done")])
        without = FakeChatModel([text_turn("done")])
        await _session(with_budget, _history(5))
        monkeypatch.setattr(
            "agent.persistent_graph.request_within_budget", lambda cm, m: m
        )
        await _session(without, _history(5))

        def sent(llm):
            return [(type(m).__name__, m.content) for m in llm.calls[0]]

        assert sent(with_budget) == sent(without)

    async def test_a_refusal_goes_out_once_more_with_fewer(self):
        llm = FakeChatModel(
            [_status_error(413, "Request Entity Too Large"), text_turn("done")]
        )
        on_error, _ = await _session(llm, _history(10))
        assert [image_totals(c)[1] for c in llm.calls] == [10, 4]
        assert not on_error.called

    async def test_a_second_refusal_is_reported(self):
        error = _status_error(400, "Request payload size exceeds the limit: 9 bytes.")
        llm = FakeChatModel([error, error, error, error])
        on_error, _ = await _session(llm, _history(10))
        assert len(llm.calls) == 2
        assert on_error.called

    async def test_a_refusal_after_the_streaming_fallback(self):
        """A server that refuses a streamed request without a readable body:
        the plain call gets the refusal."""

        class ResponseNotRead(Exception):
            pass

        llm = FakeChatModel(
            [
                ResponseNotRead("no body"),
                _status_error(413, "Request Entity Too Large"),
                text_turn("done"),
            ]
        )
        config = _loop_config()
        config.limits = SimpleNamespace(llm_inproc_retries=1)
        on_error, _ = await _session(llm, _history(10), config=config)
        assert [image_totals(c)[1] for c in llm.calls] == [10, 10, 4]
        assert not on_error.called

    async def test_the_third_try_after_two_drops_carries_fewer(self):
        llm = FakeChatModel([_dropped(), _dropped(), text_turn("done")])
        on_error, _ = await _session(llm, _history(10))
        assert [image_totals(c)[1] for c in llm.calls] == [10, 10, 4]
        assert not on_error.called


# ---------------------------------------------------------------------------
# Subagents
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestSubagent:
    async def _run(self, tmp_path, script, *, pages, **llm):
        parent_ctx, _ = make_parent(tmp_path)
        entry = explorer_entry(**({"llm": llm} if llm else {}))
        driver, fake, build = await make_driver(
            parent_ctx,
            script,
            entry=entry,
            messages=[SystemMessage(content="sys")] + _history(pages),
        )
        try:
            return await driver.run("Which page has the total?"), fake, build
        finally:
            await driver.close()

    async def test_forty_megabytes_go_out_within_the_budget(self, tmp_path):
        result, fake, _ = await self._run(tmp_path, [text_turn("p7")], pages=20)
        assert result.status == "completed"
        assert image_totals(fake.calls[0])[0] <= 25 * MB
        assert _pages(fake.calls[0])[-1] == "p19"

    async def test_its_own_limit_applies(self, tmp_path):
        _, fake, build = await self._run(
            tmp_path, [text_turn("p7")], pages=10, max_request_image_bytes=6 * MB
        )
        assert build.context_manager.image_budget.max_bytes == 6 * MB
        assert image_totals(fake.calls[0])[0] <= 6 * MB

    async def test_a_refusal_goes_out_once_more_with_fewer(self, tmp_path):
        result, fake, _ = await self._run(
            tmp_path,
            [_status_error(413, "Request Entity Too Large"), text_turn("p7")],
            pages=10,
        )
        assert result.status == "completed"
        assert [image_totals(c)[1] for c in fake.calls] == [10, 4]


# ---------------------------------------------------------------------------
# Where the limits come from
# ---------------------------------------------------------------------------


def _worker(llm: dict) -> SimpleNamespace:
    from shared.runtime.core.loader import _apply_settings_matrix, _parse_llm_config

    data = _apply_settings_matrix({"llm": dict(llm)}, set(llm))
    return SimpleNamespace(**request_image_limits(_parse_llm_config(data["llm"])))


class TestSettings:
    def test_the_default_and_a_familys_own_value(self):
        assert _worker({"model": "some-model"}).max_request_image_bytes == 25 * MB
        assert _worker({"model": "some-model"}).max_request_images is None
        for model in ("gemini-3-pro", "gemini-4-carbon", "gemini-4-neon"):
            assert _worker({"model": model}).max_request_image_bytes == 15 * MB
        assert _worker({"model": "claude-haiku-4-5"}).max_request_images == 100

    def test_an_expert_or_job_value_wins(self):
        limits = _worker(
            {
                "model": "gemini-4-carbon",
                "max_request_image_bytes": 0,
                "max_request_images": 3,
            }
        )
        assert limits.max_request_image_bytes == 0
        assert limits.max_request_images == 3

    def test_a_config_frozen_before_the_setting_gets_the_default(self):
        from shared.runtime.core.loader import _parse_llm_config

        limits = request_image_limits(_parse_llm_config({"model": "gpt-4o"}))
        assert limits["max_request_image_bytes"] == DEFAULT_MAX_REQUEST_IMAGE_BYTES
        assert request_image_limits(MagicMock()) == limits

    @pytest.mark.parametrize(
        ("params", "expected"),
        [
            (
                {"max_request_images": 8, "max_request_image_bytes": 0},
                {"max_request_images": 8, "max_request_image_bytes": 0},
            ),
            ({"max_request_images": "x", "max_request_image_bytes": -1}, {}),
            (None, {}),
        ],
    )
    def test_a_models_own_limits_reach_the_dispatched_config(self, params, expected):
        from orchestrator.services.dispatch_credentials import _model_limits
        from shared.runtime.core.model_registry import _catalog_row_to_meta

        for row in (
            {"provider_kind": "system", "provider_ref": "openai"},
            {
                "provider_kind": "endpoint",
                "provider_ref": "e",
                "endpoint_base_url": "http://vllm:8000/v1",
                "endpoint_label": "vllm",
            },
        ):
            meta = _catalog_row_to_meta(
                {**row, "model_id": "my-model", "params_json": params}
            )
            assert _model_limits(meta) == expected


def test_nothing_sleeps_on_a_refusal(monkeypatch):
    """A refusal is no outage: the next try goes out at once."""
    slept = []

    async def _sleep(delay, *a, **kw):
        slept.append(delay)

    real = asyncio.sleep
    monkeypatch.setattr(
        "agent.persistent_graph._SESSION_LLM_RETRY_BASE_DELAY", 30.0, raising=True
    )

    async def main():
        llm = FakeChatModel(
            [_status_error(413, "Request Entity Too Large"), text_turn("done")]
        )
        monkeypatch.setattr(asyncio, "sleep", lambda d=0, *a, **k: _spy(d))

        async def _spy(d):
            await _sleep(d)
            await real(0)

        await _session(llm, _history(10))

    asyncio.run(main())
    assert max(slept, default=0) < 1
