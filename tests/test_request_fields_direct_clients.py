"""The callers that build their own model client send a row's request fields.

Most calls go through the model factories (tests/test_request_fields.py). These
do not: the vision helper, the citation check, read-aloud's rewrite and the
message triage. Each is checked on the request it really sends, against a
server in this process.
Design: knowledge-base/knowledge/features/browser_live_talk.md §4.12.
"""

from __future__ import annotations

from contextlib import nullcontext
import json
import os
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

os.environ.setdefault("VECTOR_DB_URL", "postgresql://test@localhost/test")

from agent.services.vision_helper import VisionHelper, vision_failed  # noqa: E402
from orchestrator.services import message_triage, tts  # noqa: E402
from orchestrator.services.capability_credentials import (  # noqa: E402
    CapabilityCredentials,
    resolve_capability_credentials,
)

PNG = (
    b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01\x08\x06"
    b"\x00\x00\x00\x1f\x15\xc4\x89"
)


class _Chat(BaseHTTPRequestHandler):
    def do_POST(self):  # noqa: N802 - the base class names it
        length = int(self.headers.get("Content-Length") or 0)
        body = json.loads(self.rfile.read(length) or b"{}")
        self.server.seen.append(body)
        stream = bool(body.get("stream"))
        message = {"role": "assistant", "content": self.server.answer}
        answer = json.dumps(
            {
                "id": "c1",
                "object": "chat.completion.chunk" if stream else "chat.completion",
                "created": 1,
                "model": "m",
                "choices": [
                    {
                        "index": 0,
                        "finish_reason": "stop",
                        "delta" if stream else "message": message,
                    }
                ],
                "usage": {
                    "prompt_tokens": 31,
                    "completion_tokens": 7,
                    "total_tokens": 38,
                },
            }
        ).encode()
        if stream:
            answer = b"data: " + answer + b"\n\ndata: [DONE]\n\n"
        self.send_response(200)
        self.send_header(
            "Content-Type", "text/event-stream" if stream else "application/json"
        )
        self.send_header("Content-Length", str(len(answer)))
        self.end_headers()
        self.wfile.write(answer)

    def log_message(self, *args):
        pass


@pytest.fixture
def provider():
    """A chat server: ``url``, ``seen`` (request bodies) and ``answer``."""
    server = ThreadingHTTPServer(("127.0.0.1", 0), _Chat)
    server.seen, server.answer, server.timeout = [], "a front desk", 5
    server.url = f"http://127.0.0.1:{server.server_address[1]}/v1"
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield server
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


class TestVision:
    @pytest.fixture(autouse=True)
    def _env(self, monkeypatch, provider):
        for name in list(os.environ):
            if name.startswith("VISION_"):
                monkeypatch.delenv(name)
        monkeypatch.setenv("VISION_BASE_URL", provider.url)
        monkeypatch.setenv("VISION_API_KEY", "sk-vision")
        monkeypatch.setenv("VISION_MODEL", "gpt-6.2-sol-ultrafast")
        monkeypatch.setenv("VISION_SERVED_MODEL", "gpt-6.2-sol")

    @pytest.mark.asyncio
    async def test_both_calls_send_them(self, monkeypatch, provider):
        monkeypatch.setenv(
            "VISION_REQUEST_FIELDS", '{"service_tier": "tier-eye-1", "max_tokens": 77}'
        )
        helper = VisionHelper()
        assert await helper.describe_image(PNG) == "a front desk"
        assert not vision_failed(await helper.describe_document_page(PNG, 1))
        assert len(provider.seen) == 2
        for body in provider.seen:
            assert body["model"] == "gpt-6.2-sol"
            assert body["service_tier"] == "tier-eye-1"
            assert body["max_tokens"] == 77

    @pytest.mark.asyncio
    async def test_a_row_without_them_sends_what_it_did(self, provider):
        await VisionHelper().describe_image(PNG)
        assert set(provider.seen[0]) == {"model", "messages", "max_tokens"}

    @pytest.mark.asyncio
    async def test_unreadable_ones_stop_the_call(self, monkeypatch, provider):
        # Sent without them the call would run at another price.
        monkeypatch.setenv("VISION_REQUEST_FIELDS", "{not json")
        answer = await VisionHelper().describe_image(PNG)
        assert vision_failed(answer)
        assert "request fields" in answer.lower()
        assert provider.seen == []

    @pytest.mark.asyncio
    async def test_the_call_is_recorded_under_the_catalog_id(self, monkeypatch):
        # Under the served name it would be priced as the plain model.
        archiver = MagicMock()
        monkeypatch.setattr("agent.core.archiver.get_archiver", lambda: archiver)
        await VisionHelper().describe_image(PNG, job_id="j1")
        assert archiver.archive.call_args.kwargs["model"] == "gpt-6.2-sol-ultrafast"

    def test_a_changed_row_builds_a_new_helper(self, monkeypatch):
        from agent.services import vision_helper

        before = vision_helper._vision_env_signature()
        monkeypatch.setenv("VISION_REQUEST_FIELDS", '{"service_tier": "b"}')
        assert vision_helper._vision_env_signature() != before


class TestCitationCheck:
    @pytest.fixture(autouse=True)
    def _env(self, monkeypatch, provider):
        for name in list(os.environ):
            if name.startswith("CITATION_LLM_"):
                monkeypatch.delenv(name)
        monkeypatch.setenv("CITATION_LLM_BASE_URL", provider.url)
        monkeypatch.setenv("CITATION_LLM_API_KEY", "sk-cite")
        monkeypatch.setenv("CITATION_LLM_MODEL", "cite-model-fast")
        monkeypatch.setenv("CITATION_LLM_SERVED_MODEL", "cite-model")

    def test_the_check_sends_them(self, monkeypatch, provider):
        from shared.runtime.core.loader import LimitsConfig
        from tests.test_citation_llm_credentials import _agent

        monkeypatch.setenv(
            "CITATION_LLM_REQUEST_FIELDS", '{"service_tier": "tier-cite-2"}'
        )
        agent = _agent()
        agent._initialize_citation_verifier(LimitsConfig())
        agent._citation_verify_aux.llm.invoke("is the source right?")
        assert provider.seen[0]["model"] == "cite-model"
        assert provider.seen[0]["service_tier"] == "tier-cite-2"

    def test_unreadable_ones_build_no_client(self, monkeypatch):
        from tests.test_citation_llm_credentials import (
            _agent,
            _init_with_captured_create_llm,
        )

        monkeypatch.setenv("CITATION_LLM_REQUEST_FIELDS", "[1]")
        agent = _agent()
        assert _init_with_captured_create_llm(agent) == []
        assert agent._citation_verify_aux is agent._auxiliary_llm


def _db(row: dict) -> MagicMock:
    db = MagicMock()
    db.get_user_settings = AsyncMock(return_value={})
    db.resolve_system_api_keys = AsyncMock(return_value={})
    db.resolve_default_for_capability = AsyncMock(return_value=row["model_id"])
    db.resolve_catalog_model = AsyncMock(return_value=row)
    return db


class TestCapabilityCredentials:
    @pytest.mark.asyncio
    async def test_the_row_brings_them(self):
        async def resolve(params):
            row = {"model_id": "aux-fast", "params_json": params, "api_key": "sk"}
            return await resolve_capability_credentials(
                capability="auxiliary",
                user_settings={},
                user_id=None,
                resolved_keys={},
                postgres_db=_db(row),
            )

        creds = await resolve({"request_fields": {"service_tier": "tier-cap-3"}})
        assert creds.request_fields == {"service_tier": "tier-cap-3"}
        assert (await resolve({})).request_fields is None
        # Unreadable: the row is not used, like one whose pin is unreadable.
        assert await resolve({"request_fields": "fast"}) is None


class TestReadAloud:
    """The rewrite before speech uses the auxiliary row."""

    @pytest.fixture(autouse=True)
    def _creds(self, monkeypatch, provider):
        for cache in (tts._audio_cache, tts._formulation_cache, tts._plan_cache):
            cache.clear()
        self.params = {"request_fields": {"service_tier": "tier-aloud-4"}}
        self.ledger = MagicMock(is_available=True, record_events=AsyncMock())

        async def resolve(*, capability, **_):
            aux = capability == "auxiliary"
            return CapabilityCredentials(
                model="gemma-4-moe-fast" if aux else "kokoro",
                served_model="gemma-4-moe" if aux else None,
                base_url=provider.url,
                api_key="sk-aloud",
                params=self.params if aux else {},
            )

        monkeypatch.setattr(tts, "_resolve_capability_credentials", resolve)

    def _check(self, bodies):
        assert bodies
        for body in bodies:
            assert body["model"] == "gemma-4-moe"
            assert body["service_tier"] == "tier-aloud-4"
            # Beside what the call sets for the model's family, not instead.
            assert body["chat_template_kwargs"] == {"enable_thinking": False}
        # Metered as the row, whose price is its own.
        events = [
            event
            for call in self.ledger.record_events.await_args_list
            for event in call.args[0]
            if event.category == "llm"
        ]
        assert {event.unit for event in events} == {"prompt-token", "completion-token"}
        assert {event.resource for event in events} == {"gemma-4-moe-fast"}

    @pytest.mark.asyncio
    async def test_the_rewrite(self, provider, monkeypatch):
        monkeypatch.setattr(tts, "_synthesize_speech", AsyncMock(return_value=b"A"))
        await tts.generate_message_tts(
            content="# Opening hours\n\n* the front desk is open **daily** from nine "
            "to five\n* the workshop only on weekdays",
            language="en",
            reformulate=True,
            user_id="u1",
            postgres_db=_db({"model_id": "x"}),
            ledger=self.ledger,
        )
        self._check(provider.seen)

    @pytest.mark.asyncio
    async def test_the_plan_and_its_second_split(self, provider):
        provider.answer = json.dumps(["word " * (tts.TTS_CHUNK_LIMIT // 4)])
        await tts.plan_tts_chunks(
            content="some **markdown**",
            user_id="u1",
            postgres_db=_db({"model_id": "x"}),
            ledger=self.ledger,
        )
        assert len(provider.seen) == 2
        self._check(provider.seen)

    @pytest.mark.asyncio
    async def test_the_stream(self, provider):
        async for _ in tts.stream_tts_chunks(
            content="some **markdown**",
            user_id="u1",
            postgres_db=_db({"model_id": "x"}),
            ledger=self.ledger,
        ):
            pass
        assert provider.seen[0]["stream"] is True
        self._check(provider.seen[:1])

    @pytest.mark.asyncio
    async def test_the_row_wins(self, provider):
        self.params = {
            "request_fields": {"chat_template_kwargs": {"enable_thinking": True}}
        }
        await tts.plan_tts_chunks(
            content="some **markdown**",
            user_id="u1",
            postgres_db=_db({"model_id": "x"}),
            ledger=self.ledger,
        )
        assert provider.seen[0]["chat_template_kwargs"] == {"enable_thinking": True}


class TestMessageTriage:
    def _db(self, provider, **row):
        return SimpleNamespace(
            get_default_llm_model=AsyncMock(return_value="gpt-6.2-sol-ultrafast"),
            transaction_scope=nullcontext,
            get_system_api_key=AsyncMock(return_value="sk-triage"),
            list_models=AsyncMock(
                return_value=[
                    {
                        "model_id": "gpt-6.2-sol-ultrafast",
                        "provider_kind": "endpoint",
                        "provider_ref": "ep-1",
                        **row,
                    }
                ]
            ),
            get_system_llm_endpoint=AsyncMock(return_value={"base_url": provider.url}),
        )

    @pytest.mark.asyncio
    async def test_it_sends_the_rows_fields_under_the_served_name(self, provider):
        provider.answer = '{"action": "interrupt", "reason": "r"}'
        db = self._db(
            provider,
            served_model_id="gpt-6.2-sol",
            params_json={"request_fields": {"service_tier": "tier-tri-5"}},
        )
        result = await message_triage.triage_message("stop", "processing", "d", db=db)
        assert result == {"action": "interrupt", "reason": "r"}
        assert provider.seen[0]["model"] == "gpt-6.2-sol"
        assert provider.seen[0]["service_tier"] == "tier-tri-5"

    @pytest.mark.asyncio
    async def test_a_plain_row_sends_what_it_did(self, provider):
        await message_triage.triage_message(
            "stop", "processing", "d", db=self._db(provider)
        )
        assert provider.seen[0]["model"] == "gpt-6.2-sol-ultrafast"
        assert set(provider.seen[0]) == {
            "model",
            "messages",
            "temperature",
            "max_tokens",
            "response_format",
        }
