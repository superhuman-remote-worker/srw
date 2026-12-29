"""Compares each proof of a Delete with the one that PostgreSQL gave before 0635.

``compared`` puts a function in front of each: it asks the older body, from the
migration that had it last, and the one of today. An older answer must stay as it
is, in every byte, because the audit of a Job that is gone keeps it.
"""

from __future__ import annotations

import re
from contextlib import asynccontextmanager
from pathlib import Path

MIGRATIONS = Path(__file__).resolve().parents[1] / (
    "src/orchestrator/database/migrations/app"
)

#: name -> migration, arguments, how it is called, what it returns
PROOFS = {
    "vm_job_terminal_packet_evidence": ("0339", "a uuid", "a", "jsonb"),
    "validate_vm_job_retained_disk_purge": (
        "0433",
        "a uuid, b boolean DEFAULT false",
        "a,b",
        "boolean",
    ),
    "vm_thread_creation_delete_evidence": ("0319", "a public.threads", "a", "jsonb"),
}


def _older(name, number):
    [migration] = MIGRATIONS.glob(f"{number}_*.sql")
    [found] = re.finditer(
        rf"^CREATE (?:OR REPLACE )?FUNCTION (public\.{name}\(.*?AS (\$\w*\$).*?\2;)",
        migration.read_text(),
        re.M | re.S,
    )
    return "CREATE FUNCTION " + found[1].replace(
        f"public.{name}", "public.before_" + name
    )


@asynccontextmanager
async def compared(db):
    """Yields a function that says how many older answers were compared."""
    try:
        await db.execute("CREATE SEQUENCE older_answers")
        for name, (number, arguments, call, returns) in PROOFS.items():
            await db.execute(_older(name, number))
            await db.execute(f"ALTER FUNCTION public.{name} RENAME TO today_{name}")
            await db.execute(
                f"""CREATE FUNCTION public.{name}({arguments}) RETURNS {returns}
                LANGUAGE plpgsql AS $$
                DECLARE older {returns}; today {returns};
                BEGIN
                    BEGIN older := public.before_{name}({call});
                    EXCEPTION WHEN check_violation THEN older := NULL; END;
                    today := public.today_{name}({call});
                    IF older IS NOT NULL THEN
                        PERFORM nextval('older_answers');
                        IF today IS DISTINCT FROM older THEN
                            RAISE EXCEPTION '{name} answered % and now %', older, today;
                        END IF;
                    END IF;
                    RETURN today;
                END $$"""
            )

        async def answers():
            return await db.fetchval(
                "SELECT CASE WHEN is_called THEN last_value ELSE 0 END "
                "FROM older_answers"
            )

        yield answers
    finally:
        for name in PROOFS:
            if await db.fetchval(
                "SELECT to_regproc($1) IS NOT NULL", f"public.today_{name}"
            ):
                await db.execute(f"DROP FUNCTION IF EXISTS public.{name}")
                await db.execute(f"ALTER FUNCTION public.today_{name} RENAME TO {name}")
            await db.execute(f"DROP FUNCTION IF EXISTS public.before_{name}")
        await db.execute("DROP SEQUENCE IF EXISTS older_answers")
