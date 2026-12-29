"""sql_schema shows a login that may only read what the owner sees.

``information_schema.table_constraints`` lists only tables the login owns or
may change, so a read-only login, the recommended setup, saw no keys.
"""

from types import SimpleNamespace

import psycopg
import pytest
from testcontainers.postgres import PostgresContainer

from agent.tools.sql.postgresql import create_postgresql_tools

_SETUP = """
CREATE SCHEMA sales;
CREATE SCHEMA hidden;
CREATE TABLE sales.customers (
    region text,
    number int,
    email text UNIQUE,
    PRIMARY KEY (region, number)
);
CREATE TABLE sales.orders (
    id int PRIMARY KEY,
    customer_region text NOT NULL,
    customer_number int NOT NULL,
    status varchar(10) DEFAULT 'open',
    CONSTRAINT orders_customer_fk FOREIGN KEY (customer_region, customer_number)
        REFERENCES sales.customers (region, number)
);
CREATE TABLE sales."OrderItems" (
    "Id" int PRIMARY KEY,
    "orderId" int REFERENCES sales.orders (id)
);
CREATE TABLE public.orders (legacy int);
CREATE TABLE public.archive (id int PRIMARY KEY);
CREATE TABLE hidden.secrets (id int PRIMARY KEY);
COMMENT ON TABLE sales.orders IS 'One row per order.
Cancelled orders stay.';
COMMENT ON COLUMN sales.orders.status IS 'open, shipped or cancelled';
COMMENT ON TABLE sales."OrderItems" IS '100% of the lines';
CREATE ROLE reader LOGIN PASSWORD 'reader';
ALTER ROLE reader SET search_path = sales;
GRANT USAGE ON SCHEMA sales TO reader;
GRANT SELECT ON ALL TABLES IN SCHEMA sales, public TO reader;
"""


@pytest.fixture(scope="module")
def pg_url():
    with PostgresContainer("postgres:16", driver=None) as pg:
        url = pg.get_connection_url()
        with psycopg.connect(url, autocommit=True) as admin:
            admin.execute(_SETUP)
        yield url


def _schema_tool(url, **login):
    conn = psycopg.connect(url, autocommit=False, **login)
    tools = create_postgresql_tools(SimpleNamespace(connection_for=lambda _: conn))
    return conn, {t.name: t for t in tools}["sql_schema"]


@pytest.fixture
def describe(pg_url):
    conn, tool = _schema_tool(pg_url, user="reader", password="reader")
    yield lambda name="": tool.invoke({"table_name": name})
    conn.close()


class TestReadOnlyLogin:
    def test_the_whole_description(self, describe):
        out = describe("sales.orders")

        assert out == (
            "Table: sales.orders\n"
            "Comment: One row per order. Cancelled orders stay.\n"
            "\n"
            "Columns (4):\n"
            "  - id: integer NOT NULL\n"
            "  - customer_region: text NOT NULL\n"
            "  - customer_number: integer NOT NULL\n"
            "  - status: character varying(10) NULL DEFAULT 'open'::character varying"
            " -- open, shipped or cancelled\n"
            "\n"
            "Constraints (3):\n"
            "  - orders_customer_fk (FOREIGN KEY): customer_region"
            " -> sales.customers.region\n"
            "  - orders_customer_fk (FOREIGN KEY): customer_number"
            " -> sales.customers.number\n"
            "  - orders_pkey (PRIMARY KEY): id\n"
            "\n"
            "Indexes (1):\n"
            "  - orders_pkey: CREATE UNIQUE INDEX orders_pkey ON sales.orders"
            " USING btree (id)\n"
        )

    def test_composite_and_unique_keys(self, describe):
        out = describe("sales.customers")

        assert "  - customers_email_key (UNIQUE): email\n" in out
        assert (
            "  - customers_pkey (PRIMARY KEY): region\n"
            "  - customers_pkey (PRIMARY KEY): number\n"
        ) in out

    def test_mixed_case_names(self, describe):
        out = describe("OrderItems")

        assert out.startswith(
            "Table: sales.OrderItems\nComment: 100% of the lines\n\nColumns (2):\n"
        )
        assert "(PRIMARY KEY): Id\n" in out
        assert "(FOREIGN KEY): orderId -> sales.orders.id\n" in out

    def test_the_list_shows_table_comments(self, describe):
        out = describe()

        assert out == (
            "Tables (5):\n"
            "\n"
            "Schema: public\n"
            "  - archive (base table)\n"
            "  - orders (base table)\n"
            "Schema: sales\n"
            "  - OrderItems (base table) -- 100% of the lines\n"
            "  - customers (base table)\n"
            "  - orders (base table) -- One row per order. Cancelled orders stay.\n"
        )

    def test_the_owner_sees_the_same(self, pg_url, describe):
        conn, tool = _schema_tool(pg_url)
        try:
            for name in ("sales.orders", "sales.customers", "sales.OrderItems"):
                assert tool.invoke({"table_name": name}) == describe(name)
        finally:
            conn.close()


class TestBareName:
    def test_is_looked_up_on_the_search_path(self, describe):
        assert describe("orders") == describe("sales.orders")

    def test_outside_the_search_path_falls_back_to_public(self, describe):
        assert describe("archive").startswith("Table: public.archive\n\nColumns (1):\n")

    @pytest.mark.parametrize(
        "name", ["nothing", "sales.nothing", "nowhere.orders", "hidden.secrets"]
    )
    def test_unknown_or_unreadable_is_not_found(self, describe, name):
        assert describe(name) == f"Table '{name}' not found."
