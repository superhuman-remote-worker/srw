"""The PostgreSQL majors SRW's app database runs on.

The bundled StatefulSet runs 15, CloudNativePG runs 16. The checkpoint tables
are written, pruned and deleted with SQL of our own beside LangGraph's, so the
tests of that code run on both. Assign the fixture under the name the module's
other fixtures already ask for::

    pg_dsn = pg_dsn_on_both_majors
"""

from __future__ import annotations

import os

import pytest
from testcontainers.community.postgres import PostgresContainer

# One image for every test of the module, for example to try the next major.
_OVERRIDE = os.getenv("VM_RECOVERY_TEST_PG_IMAGE")
PG_IMAGES = (_OVERRIDE,) if _OVERRIDE else ("postgres:15", "postgres:16")


@pytest.fixture(scope="module", params=PG_IMAGES)
def pg_dsn_on_both_majors(request):
    try:
        container = PostgresContainer(request.param)
        container.start()
    except Exception as exc:
        pytest.skip(f"local PostgreSQL container unavailable: {exc}")
    try:
        yield container.get_connection_url().replace(
            "postgresql+psycopg2", "postgresql"
        )
    finally:
        container.stop()
