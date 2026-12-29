"""What a catalog row with request fields costs.

A field like ``service_tier`` changes the price of a call, so such a row never
gets the plain model's price: either the row brings its own, or its calls are
shown without one.
Design: knowledge-base/knowledge/features/browser_live_talk.md §4.12.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import asyncpg
import pytest
import pytest_asyncio
from testcontainers.postgres import PostgresContainer

from orchestrator.database.postgres import PostgresDB
from orchestrator.services.openrouter_pricing import (
    LlmTokenPrices,
    has_own_price,
    row_prices,
    row_prices_problem,
    sync_catalog_llm_rates,
)
from orchestrator.services.usage_ledger import UsageRates
from tests.test_openrouter_pricing import FakeConn, FakePool, _Timeline

ROOT = Path(__file__).resolve().parents[1]
FIELDS = {"service_tier": "ultrafast"}
OWN = {"input": 6, "cached_input": 0.3, "output": 30.5}
#: Per token, as the ledger prices.
OWN_RATES = {
    "prompt-token": Decimal("0.000006"),
    "cached-prompt-token": Decimal("0.0000003"),
    "cache-write-prompt-token": Decimal("0.000006"),
    "completion-token": Decimal("0.0000305"),
}
#: The plain model's list price: never right for the row with fields.
PLAIN = {"openai/gpt-6.2-sol": LlmTokenPrices(Decimal("0.000002"), Decimal("0.00001"))}


def _model(model_id="gpt-6.2-sol", **params):
    return {"model_id": model_id, "params_json": params or None}


async def _sync(*models, prices=PLAIN):
    conn = FakeConn()

    async def catalog():
        return list(models)

    await sync_catalog_llm_rates(FakePool(conn), catalog, prices=prices)
    return conn.existing


class TestRates:
    @pytest.mark.asyncio
    async def test_a_plain_row_keeps_the_list_price(self):
        rates = await _sync(_model())
        assert rates[("gpt-6.2-sol", "prompt-token")] == Decimal("0.000002")

    @pytest.mark.asyncio
    async def test_a_row_with_fields_never_gets_the_plain_models_price(self):
        assert await _sync(_model(request_fields=FIELDS)) == {}

    @pytest.mark.asyncio
    async def test_unless_the_admin_maps_it(self):
        rates = await _sync(
            _model(
                "gpt-6.2-sol-x", request_fields=FIELDS, pricing_id="openai/gpt-6.2-sol"
            )
        )
        assert rates[("gpt-6.2-sol-x", "prompt-token")] == Decimal("0.000002")

    @pytest.mark.parametrize("fields", [FIELDS, None])
    @pytest.mark.asyncio
    async def test_the_rows_own_price_wins_over_every_list(self, fields):
        rates = await _sync(
            _model(
                request_fields=fields,
                pricing_id="openai/gpt-6.2-sol",
                rate_usd_per_million_tokens=OWN,
            )
        )
        assert rates == {("gpt-6.2-sol", unit): r for unit, r in OWN_RATES.items()}

    @pytest.mark.asyncio
    async def test_an_own_price_needs_no_network(self):
        # An installation that cannot reach OpenRouter, and one other row that
        # would be priced from there.
        line = _Timeline(
            [
                _model(
                    "a-fast", request_fields=FIELDS, rate_usd_per_million_tokens=OWN
                ),
                _model("gpt-5.5"),
            ],
            prices={},
        )
        line.stop_when = lambda: len(line.waits) >= 1
        await line.run()
        assert line.conn.existing == {
            ("a-fast", unit): rate for unit, rate in OWN_RATES.items()
        }

    @pytest.mark.asyncio
    async def test_a_changed_own_price_is_written_at_the_next_check(self):
        row = _model("a-fast", request_fields=FIELDS, rate_usd_per_million_tokens=OWN)
        line = _Timeline([row])

        def change():
            line.catalog = [
                _model(
                    "a-fast",
                    request_fields=FIELDS,
                    rate_usd_per_million_tokens={**OWN, "output": 41},
                )
            ]

        line.on_wait = change
        line.stop_when = lambda: len(line.waits) >= 2
        cleared = []

        class Cache:
            def invalidate(self):
                cleared.append(line.now)

        await line.run(usage_rates=Cache())
        assert line.conn.existing[("a-fast", "completion-token")] == Decimal("0.000041")
        assert cleared == [0.0, 60.0]
        assert line.fetched_at == []


class TestOwnPrice:
    def test_what_counts_as_one(self):
        assert has_own_price({"rate_usd_per_million_tokens": OWN})
        assert has_own_price({"pricing_id": "openai/gpt-6.2-sol"})
        assert not has_own_price({"pricing_id": " "})
        assert not has_own_price({})
        assert not has_own_price(None)

    def test_it_is_read_per_million(self):
        assert row_prices({"rate_usd_per_million_tokens": OWN}).rates() == OWN_RATES
        assert row_prices({}) is None
        # Written past the check: no price, never a guessed one.
        assert row_prices({"rate_usd_per_million_tokens": {"input": 1}}) is None

    @pytest.mark.parametrize(
        "value, says",
        [
            (6, "object"),
            ({"input": 6}, "output"),
            ({"input": 6, "output": "30"}, "'output'"),
            ({"input": 6, "output": True}, "'output'"),
            ({"input": -1, "output": 3}, "'input'"),
            ({"input": 6, "output": 30, "per_call": 1}, "'per_call'"),
        ],
    )
    def test_a_wrong_one_is_refused_with_its_field(self, value, says):
        assert says in row_prices_problem(value)

    def test_a_right_one_is_not(self):
        assert row_prices_problem(OWN) is None
        assert row_prices_problem({"input": 0, "output": 0, "cache_write": 1}) is None
        assert row_prices_problem(None) is None


@pytest.fixture(scope="module")
def pg_dsn():
    with PostgresContainer("postgres:16-alpine") as postgres:
        yield postgres.get_connection_url().replace("postgresql+psycopg2", "postgresql")


@pytest_asyncio.fixture
async def db(pg_dsn):
    conn = await asyncpg.connect(pg_dsn)
    try:
        if not await conn.fetchval("SELECT to_regclass('public.models')"):
            await conn.execute(
                (ROOT / "src/orchestrator/database/schema_current.sql").read_text()
            )
    finally:
        await conn.close()
    store = PostgresDB(connection_string=pg_dsn, min_connections=1, max_connections=2)
    await store.connect()
    try:
        await store.execute("SET search_path TO public")
        await store.execute("TRUNCATE models, usage_rates CASCADE")
        yield store
    finally:
        await store.close()


@pytest.mark.asyncio
async def test_a_rate_from_before_the_fields_is_not_used_any_more(db):
    """An admin adds fields to a row that already had the list price: from then
    on its calls have no price, until the row gets one."""

    async def catalog():
        return await db.list_models()

    async def price():
        rate = await UsageRates(db.pool).resolve(
            "llm",
            "gpt-6.2-sol",
            "prompt-token",
            datetime.now(timezone.utc) + timedelta(seconds=1),
        )
        return None if rate is None else Decimal(rate).normalize()

    row = await db.create_model(
        provider_kind="system",
        provider_ref="openai",
        model_id="gpt-6.2-sol",
        display_label="Sol",
        capabilities=["chat"],
        family="gpt-6-2",
    )
    await sync_catalog_llm_rates(db.pool, catalog, prices=PLAIN)
    assert await price() == Decimal("0.000002")

    await db.update_model(str(row["id"]), params_json={"request_fields": FIELDS})
    assert await price() is None
    await sync_catalog_llm_rates(db.pool, catalog, prices=PLAIN)
    assert await price() is None

    await db.update_model(
        str(row["id"]),
        params_json={"request_fields": FIELDS, "rate_usd_per_million_tokens": OWN},
    )
    await sync_catalog_llm_rates(db.pool, catalog, prices=PLAIN)
    assert await price() == Decimal("0.000006")

    # An empty object is no fields: the row is the plain model again.
    await db.update_model(str(row["id"]), params_json={"request_fields": {}})
    await sync_catalog_llm_rates(db.pool, catalog, prices=PLAIN)
    assert await price() == Decimal("0.000002")
