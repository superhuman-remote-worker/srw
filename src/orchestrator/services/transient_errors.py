"""Is an error the database or the network being away, or something that stays?

A caller that retries needs one answer to that, so the list lives here once.
Anything that is not named is not an outage: retried, it would fail the same
way every time.
"""

from __future__ import annotations

import asyncpg
import httpx

#: Problems with a file on disk are ``OSError`` too, and a retry finds the
#: same file.
_FILE_ERRORS = (
    FileNotFoundError,
    FileExistsError,
    IsADirectoryError,
    NotADirectoryError,
    PermissionError,
)

_DATABASE_ERRORS = (
    asyncpg.PostgresConnectionError,
    asyncpg.InterfaceError,  # connection or pool closed under the caller
    asyncpg.OperatorInterventionError,  # shutdown, start-up, cancelled query
    asyncpg.InsufficientResourcesError,  # too many connections, disk full
    asyncpg.PostgresSystemError,  # I/O error on the server
    asyncpg.TransactionRollbackError,  # deadlock, serialization failure
    asyncpg.LockNotAvailableError,
    asyncpg.ReadOnlySQLTransactionError,  # a standby during a failover
    asyncpg.InvalidAuthorizationSpecificationError,  # credentials in rotation
)


def is_outage(exc: BaseException) -> bool:
    """The database or the network was not there; a later attempt can pass.

    ``OSError`` covers timeouts, refused and reset connections, name lookups
    and TLS failures.
    """
    if isinstance(exc, _FILE_ERRORS):
        return False
    if isinstance(exc, asyncpg.InterfaceError) and isinstance(exc, ValueError):
        # A malformed query argument: the value is wrong, the connection fine.
        return False
    return isinstance(exc, (OSError, httpx.TransportError, *_DATABASE_ERRORS))


__all__ = ["is_outage"]
