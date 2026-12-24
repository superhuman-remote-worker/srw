"""Restricted models at run time: the default order (Layer 2) and the delivery
backstop (Layer 3), over the real injectors with a fake store.

* A chat slot the run's user may not use is refused (``not_allowed``).
* A helper slot falls back to the next allowed model, or is cleared, and the
  skip is recorded as a notice — never a refusal.
* A non-admin's uncatalogued model is refused even with an explicit route (D8).
* The capability resolver, the voice capability flags and Preferences follow
  the same order.

Design: knowledge-base/knowledge/features/restricted_models.md (§ Build
decisions B4/B5/B7/B9/B10, WP2).
"""

from __future__ import annotations

import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from orchestrator.services import capability_credentials as cc
from orchestrator.services import dispatch_credentials as dc
from orchestrator.services import job_dispatch_credentials as jdc
from orchestrator.services.model_availability import (
    REASON_NOT_ALLOWED,
    ModelUnavailable,
)
from orchestrator.services.model_grants import allowed_default, first_allowed_model
from shared.runtime.core.model_access import MODEL_DENIED_KEY
from shared.runtime.core.model_registry import ModelMeta, UnknownModelError

LOGGER = logging.getLogger("test.restricted-models")
KEY = "sk-system-openai"
USER = "00000000-0000-0000-0000-0000000000aa"


def _meta(model_id, *, capability="chat"):
    return ModelMeta(
        model_id=model_id,
        provider="openai",
        family="default",
        display_name=model_id,
        origin="catalog",
        api_key_ref="openai",
        capability=capability,
    )


#: The catalog: (model_id, capabilities, access, display label).
CATALOG = [
    ("a-open", ["chat", "auxiliary"], "everyone", "A open"),
    ("b-restricted", ["chat", "auxiliary"], "restricted", "B restricted"),
    ("c-open", ["chat", "auxiliary"], "everyone", "C open"),
    ("tts-open", ["tts"], "everyone", "TTS open"),
    ("tts-restricted", ["tts"], "restricted", "TTS restricted"),
    ("img-restricted", ["image_generation"], "restricted", "Image"),
]


class _Store:
    def __init__(self, *, pins=None, settings=None):
        self.pins = dict(pins or {})
        self.settings = dict(settings or {})
        self.context: dict = {}

    async def resolve_system_api_keys(self):
        return {"openai": KEY}

    async def get_user_settings(self, user_id):
        return dict(self.settings)

    async def get_user_llm_endpoint(self, endpoint_id):
        return None

    async def list_system_llm_endpoints(self):
        return []

    async def resolve_default_for_capability(self, kind):
        pin = self.pins.get(kind)
        if kind in ("citation", "search_fallback", "image_generation"):
            return pin
        row = next((r for r in CATALOG if r[0] == pin), None)
        if row and row[2] == "everyone":
            return pin
        if kind == "image_generation":
            return None
        rows = await self.list_models_by_capability_alphabetical(kind)
        return rows[0]["model_id"] if rows else None

    async def list_models_by_capability_alphabetical(
        self, capability, *, include_restricted=False
    ):
        rows = [
            {"model_id": m, "access": access, "display_label": label}
            for m, caps, access, label in CATALOG
            if capability in caps and (include_restricted or access == "everyone")
        ]
        return sorted(rows, key=lambda r: r["display_label"])

    async def resolve_catalog_model(self, model_id, *, capability="chat"):
        row = next((r for r in CATALOG if r[0] == model_id), None)
        if row is None or capability not in row[1]:
            return None
        return {
            "catalog_id": model_id,
            "provider_kind": "system",
            "provider_ref": "openai",
            "model_id": model_id,
            "params_json": {},
            "enabled": True,
            "access": row[2],
        }

    async def catalog_model_states(self, model_id):
        return []

    async def merge_job_context(self, job_id, updates):
        self.context.update(updates)
        return True


def _resolver():
    metas = {m: _meta(m) for m, *_ in CATALOG}

    async def resolve(model_id, capability="chat"):
        if model_id not in metas:
            raise UnknownModelError(model_id)
        return metas[model_id]

    return AsyncMock(side_effect=resolve)


def _grants(
    *, denied=("b-restricted", "tts-restricted", "img-restricted"), selection=None
):
    return {MODEL_DENIED_KEY: list(denied), "model_selection": selection}


def _deps(store, grants):
    resolve_model = _resolver()

    async def resolve_grants(user_id, project_ids):
        return grants

    service = dc.DispatchCredentialDependencies(
        store=store,
        logger=LOGGER,
        resolve_model=resolve_model,
        resolve_model_grants=resolve_grants,
    )

    async def model_creds(**kwargs):
        return await dc.inject_model_credentials(**kwargs, dependencies=service)

    async def env_creds(**kwargs):
        return await dc.inject_env_key_credentials(**kwargs, dependencies=service)

    async def search_creds(config_override, **kwargs):
        return await dc.inject_search_credentials(
            config_override, **kwargs, dependencies=service
        )

    async def image_creds(config_override, **kwargs):
        return await dc.inject_image_credentials(
            config_override, **kwargs, dependencies=service
        )

    job_deps = jdc.DispatchCredentialDependencies(
        store=store,
        logger=LOGGER,
        resolve_model=resolve_model,
        inject_model_credentials=model_creds,
        inject_env_key_credentials=env_creds,
        inject_search_credentials=search_creds,
        inject_image_credentials=image_creds,
        inject_system_kb_embedding_profile=AsyncMock(return_value=None),
        dispatch_llm_provider_fallback=dc.dispatch_llm_provider_fallback,
        nested_model_slots=dc.nested_model_slots,
        resolve_model_grants=resolve_grants,
    )
    return service, job_deps


def _job():
    return {"id": "job-1", "user_id": USER, "project_id": None}


# ---------------------------------------------------------------------------
# The default order
# ---------------------------------------------------------------------------


class TestDefaultOrder:
    @pytest.mark.asyncio
    async def test_first_allowed_includes_a_restricted_row_the_user_is_listed_for(self):
        store = _Store()
        listed = _grants(denied=())
        assert await first_allowed_model(store, "chat", listed) == "a-open"
        # B10: a user listed for the restricted row can fall back to it.
        only_b = _grants(denied=(), selection=["b-restricted"])
        assert await first_allowed_model(store, "chat", only_b) == "b-restricted"
        # An admin's fallback never takes a restricted row (decision 6).
        assert await first_allowed_model(store, "tts", None) == "tts-open"

    @pytest.mark.asyncio
    async def test_system_pin_then_first_allowed_then_none(self):
        store = _Store(pins={"chat": "c-open"})
        assert await allowed_default(store, "chat", _grants()) == "c-open"
        # A list that leaves out the system default (A7): the first allowed.
        assert (
            await allowed_default(store, "chat", _grants(selection=["a-open"]))
            == "a-open"
        )
        assert await allowed_default(store, "chat", _grants(selection=[])) is None

    @pytest.mark.asyncio
    async def test_a_skipped_system_pin_is_a_notice(self):
        """A7/A10: a list that leaves out the system default runs on its own
        model, and the run records which default it skipped."""
        store = _Store(pins={"chat": "c-open", "citation": "c-open"})
        notices: list[dict] = []
        used = await allowed_default(
            store, "chat", _grants(selection=["a-open"]), notices=notices, slot="llm"
        )
        assert used == "a-open"
        assert notices == [
            {
                "slot": "llm",
                "skipped": "c-open",
                "reason": "not_allowed",
                "used": "a-open",
                "source": "system.default_chat_model",
            }
        ]
        # A pin-only kind is switched off, and says so.
        await allowed_default(
            store,
            "citation",
            _grants(selection=["a-open"]),
            capability="chat",
            notices=notices,
        )
        assert notices[-1]["slot"] == "citation" and notices[-1]["used"] is None
        # Nothing skipped, nothing recorded; admins never skip.
        notices.clear()
        await allowed_default(store, "chat", _grants(), notices=notices)
        await allowed_default(store, "chat", None, notices=notices)
        assert notices == []

    @pytest.mark.asyncio
    async def test_admission_records_the_skipped_system_defaults(self):
        from types import SimpleNamespace

        from orchestrator.services.session_config_resolution import (
            resolve_default_models,
        )

        store = _Store(pins={"chat": "c-open", "auxiliary": "c-open"})
        store.get_user_settings = AsyncMock(return_value={})

        async def grants_for(_user, _scope):
            return _grants(selection=["a-open"])

        deps = SimpleNamespace(store=store, resolve_model_grants=grants_for)
        notices: list[dict] = []
        layer = await resolve_default_models("u1", dependencies=deps, notices=notices)
        assert layer["llm"]["model"] == "a-open"
        assert {(n["slot"], n["skipped"], n["used"]) for n in notices} == {
            ("llm", "c-open", "a-open"),
            ("auxiliary", "c-open", "a-open"),
        }

    @pytest.mark.asyncio
    async def test_the_create_form_shows_the_default_the_list_user_gets(
        self, monkeypatch
    ):
        """The expert create forms' "Default (X)" follows the default order:
        a personal default off the list is skipped, and a system default off
        the list shows the first model the list allows."""
        from orchestrator.services import model_grants
        from orchestrator.services.expert_catalog import ExpertCatalogService

        async def grants_for(_store, _user_id):
            return _grants(selection=["a-open"])

        monkeypatch.setattr(model_grants, "account_model_grants", grants_for)
        service = ExpertCatalogService.__new__(ExpertCatalogService)
        service.store = _Store(
            pins={"chat": "c-open"}, settings={"default_model": "b-restricted"}
        )
        effective = await service.compute_expert_effective_models({}, "u")
        assert effective["model"]["model"] == "a-open"
        assert effective["model"]["source"] == "system_default"
        assert effective["model"]["skipped_account_default"] == {
            "model": "b-restricted",
            "reason": "not_allowed",
        }

    @pytest.mark.asyncio
    async def test_pin_only_kinds_never_take_step_four(self):
        store = _Store(pins={"citation": "b-restricted"})
        assert (
            await allowed_default(store, "citation", _grants(), capability="chat")
            is None
        )
        assert await allowed_default(store, "citation", None, capability="chat") == (
            "b-restricted"
        )


# ---------------------------------------------------------------------------
# The job injector
# ---------------------------------------------------------------------------


class TestJobInjector:
    @pytest.mark.asyncio
    async def test_a_restricted_main_model_is_refused_not_routed(self):
        store = _Store()
        _service, deps = _deps(store, _grants())
        override = {"llm": {"model": "b-restricted"}}
        with pytest.raises(ModelUnavailable) as raised:
            await jdc.inject_dispatch_credentials(_job(), override, dependencies=deps)
        [entry] = raised.value.entries
        assert (entry.slot, entry.model, entry.reason) == (
            "llm",
            "b-restricted",
            REASON_NOT_ALLOWED,
        )
        assert "not available to you" in raised.value.message()
        assert "api_key" not in override["llm"]

    @pytest.mark.asyncio
    async def test_an_admin_runs_it(self):
        store = _Store()
        _service, deps = _deps(store, None)
        override = {"llm": {"model": "b-restricted"}}
        await jdc.inject_dispatch_credentials(_job(), override, dependencies=deps)
        assert override["llm"]["api_key"] == KEY

    @pytest.mark.asyncio
    async def test_a_restricted_auxiliary_model_falls_back_with_a_notice(self):
        store = _Store(pins={"auxiliary": "c-open"})
        _service, deps = _deps(store, _grants())
        override = {"llm": {"model": "a-open"}, "auxiliary": {"model": "b-restricted"}}
        await jdc.inject_dispatch_credentials(_job(), override, dependencies=deps)
        assert override["auxiliary"]["model"] == "c-open"
        assert override["auxiliary"]["api_key"] == KEY
        [notice] = store.context["model_notices"]
        assert notice["slot"] == "auxiliary"
        assert notice["skipped"] == "b-restricted"
        assert notice["used"] == "c-open"

    @pytest.mark.asyncio
    async def test_with_nothing_allowed_the_auxiliary_slot_is_cleared(self):
        store = _Store()
        _service, deps = _deps(store, _grants(selection=["a-open"], denied=()))
        override = {"llm": {"model": "a-open"}, "auxiliary": {"model": "c-open"}}
        # "a-open" is allowed and has auxiliary: it is the fallback.
        await jdc.inject_dispatch_credentials(_job(), override, dependencies=deps)
        assert override["auxiliary"]["model"] == "a-open"

        store = _Store()
        only_tts = _grants(selection=["a-open"], denied=())
        only_tts["model_selection"] = ["a-open"]
        _service, deps = _deps(store, {**only_tts, "model_selection": ["a-open"]})
        override = {
            "llm": {"model": "a-open", "summarization": {"model": "c-open"}},
        }
        await jdc.inject_dispatch_credentials(_job(), override, dependencies=deps)
        # A summarization model the user may not use falls back to the main one.
        assert "model" not in override["llm"]["summarization"]

    @pytest.mark.asyncio
    async def test_a_restricted_helper_agent_model_is_refused(self):
        store = _Store()
        _service, deps = _deps(store, _grants())
        override = {
            "llm": {"model": "a-open"},
            "subagents": {"roster": {"critic": {"llm": {"model": "b-restricted"}}}},
        }
        with pytest.raises(ModelUnavailable) as raised:
            await jdc.inject_dispatch_credentials(_job(), override, dependencies=deps)
        assert [e.slot for e in raised.value.entries] == ["subagents.roster.critic.llm"]

    @pytest.mark.asyncio
    async def test_d8_an_uncatalogued_model_with_a_provider_is_refused_for_a_non_admin(
        self,
    ):
        store = _Store()
        _service, deps = _deps(store, _grants())
        override = {"llm": {"model": "claude-upstream-name", "provider": "openai"}}
        with pytest.raises(ModelUnavailable) as raised:
            await jdc.inject_dispatch_credentials(_job(), override, dependencies=deps)
        assert raised.value.entries[0].reason == "unknown"
        # An admin keeps the explicit-route exception (unavailable_model_handling D1).
        _service, admin_deps = _deps(_Store(), None)
        override = {"llm": {"model": "claude-upstream-name", "provider": "openai"}}
        await jdc.inject_dispatch_credentials(_job(), override, dependencies=admin_deps)
        assert override["llm"]["provider"] == "openai"

    @pytest.mark.asyncio
    async def test_a_restricted_tts_pick_falls_back_to_the_next_allowed(self):
        store = _Store(settings={"default_tts_model": "tts-restricted"})
        _service, deps = _deps(store, _grants())
        override = {"llm": {"model": "a-open"}}
        await jdc.inject_dispatch_credentials(_job(), override, dependencies=deps)
        assert override["env_keys"]["TTS_MODEL"] == "tts-open"
        assert any(
            n["skipped"] == "tts-restricted" for n in store.context["model_notices"]
        )

    @pytest.mark.asyncio
    async def test_an_account_default_the_user_may_not_use_falls_back(self):
        # A3: the account default names a model restricted afterwards.
        store = _Store(
            settings={"default_model": "b-restricted"}, pins={"chat": "c-open"}
        )
        _service, deps = _deps(store, _grants())
        out = await jdc.inject_dispatch_credentials(_job(), None, dependencies=deps)
        assert out["llm"]["model"] == "c-open"


# ---------------------------------------------------------------------------
# The session injector
# ---------------------------------------------------------------------------


class TestSessionInjector:
    @pytest.mark.asyncio
    async def test_a_restricted_session_model_is_refused(self):
        service, _job_deps = _deps(_Store(), _grants())
        with pytest.raises(ModelUnavailable) as raised:
            await dc.inject_thread_dispatch_credentials(
                {"llm": {"model": "b-restricted"}},
                user_id=USER,
                dependencies=service,
            )
        assert raised.value.entries[0].reason == REASON_NOT_ALLOWED

    @pytest.mark.asyncio
    async def test_a_restricted_session_auxiliary_falls_back(self):
        store = _Store(pins={"auxiliary": "c-open"})
        service, _job_deps = _deps(store, _grants())
        notices: list = []
        out = await dc.inject_thread_dispatch_credentials(
            {"llm": {"model": "a-open"}, "auxiliary": {"model": "b-restricted"}},
            user_id=USER,
            notices=notices,
            dependencies=service,
        )
        assert out["auxiliary"]["model"] == "c-open"
        assert notices and notices[0]["skipped"] == "b-restricted"

    @pytest.mark.asyncio
    async def test_a_restricted_vision_pick_falls_back(self):
        store = _Store(
            settings={"default_vision_model": "b-restricted"},
            pins={"vision": "c-open"},
        )
        service, _job_deps = _deps(store, _grants())
        notices: list = []
        out = await dc.inject_thread_dispatch_credentials(
            {"llm": {"model": "a-open"}},
            user_id=USER,
            user_settings=store.settings,
            notices=notices,
            dependencies=service,
        )
        assert out["env_keys"]["VISION_MODEL"] == "c-open"
        assert [n["skipped"] for n in notices if n["slot"] == "vision"] == [
            "b-restricted"
        ]


# ---------------------------------------------------------------------------
# The capability resolver (search, fetch, image, TTS and Whisper routes)
# ---------------------------------------------------------------------------


class TestCapabilityResolver:
    @pytest.mark.asyncio
    async def test_a_pick_the_user_may_not_use_falls_back(self):
        store = _Store(pins={"tts": "tts-open"})
        notices: list = []
        creds = await cc.resolve_capability_credentials(
            capability="tts",
            user_settings={"default_tts_model": "tts-restricted"},
            user_id=USER,
            resolved_keys={"openai": KEY},
            postgres_db=store,
            grants=_grants(),
            notices=notices,
        )
        assert creds.model == "tts-open"
        assert notices[0]["skipped"] == "tts-restricted"

    @pytest.mark.asyncio
    async def test_pin_only_image_generation_is_not_configured(self):
        store = _Store(pins={"image_generation": "img-restricted"})
        creds = await cc.resolve_capability_credentials(
            capability="image_generation",
            user_settings={},
            user_id=USER,
            resolved_keys={"openai": KEY},
            postgres_db=store,
            grants=_grants(),
        )
        assert creds is None

    @pytest.mark.asyncio
    async def test_unchecked_callers_keep_the_old_order(self):
        store = _Store()
        creds = await cc.resolve_capability_credentials(
            capability="tts",
            user_settings={"default_tts_model": "tts-restricted"},
            user_id=USER,
            resolved_keys={"openai": KEY},
            postgres_db=store,
        )
        assert creds.model == "tts-restricted"


# ---------------------------------------------------------------------------
# The voice capability flags
# ---------------------------------------------------------------------------


class TestVoiceCapabilities:
    @pytest.mark.asyncio
    async def test_the_mic_reflects_what_the_user_may_use(self):
        from orchestrator.services import voice

        store = _Store(settings={"default_tts_model": "tts-restricted"})
        deps = SimpleNamespace(
            store=store,
            logger=LOGGER,
            ledger=None,
            resolve_account_model_grants=AsyncMock(
                return_value=_grants(denied=("tts-restricted", "tts-open"))
            ),
        )
        flags = await voice.voice_capabilities(user_id=USER, dependencies=deps)
        assert flags["tts"] is False
        deps.resolve_account_model_grants.return_value = _grants()
        flags = await voice.voice_capabilities(user_id=USER, dependencies=deps)
        assert flags["tts"] is True
