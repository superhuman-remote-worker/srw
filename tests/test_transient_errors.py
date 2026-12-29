"""The one list of what counts as the database or the network being away."""

import socket
import ssl

import asyncpg
import httpx
import pytest

from orchestrator.services.transient_errors import is_outage


@pytest.mark.parametrize(
    "error",
    [
        TimeoutError(),
        ConnectionRefusedError("connection refused"),
        socket.gaierror(-3, "Temporary failure in name resolution"),
        ssl.SSLCertVerificationError("certificate has expired"),
        httpx.ConnectError("no route to host"),
        asyncpg.ConnectionDoesNotExistError("closed in the middle"),
        asyncpg.InterfaceError("pool is closed"),
        asyncpg.AdminShutdownError("terminating connection"),
        asyncpg.CannotConnectNowError("the database system is starting up"),
        asyncpg.TooManyConnectionsError("sorry, too many clients already"),
        asyncpg.DiskFullError("no space left on device"),
        asyncpg.QueryCanceledError("statement timeout"),
        asyncpg.DeadlockDetectedError("deadlock detected"),
        asyncpg.InvalidPasswordError("password authentication failed"),
    ],
    ids=lambda error: type(error).__name__,
)
def test_an_outage(error):
    assert is_outage(error)


@pytest.mark.parametrize(
    "error",
    [
        ValueError("unsupported value"),
        RuntimeError("connection reset by peer"),  # only the text says so
        KeyError("merged_fragment"),
        FileNotFoundError("config/experts/gone/config.yaml"),
        PermissionError("config/experts/x/config.yaml"),
        asyncpg.UndefinedColumnError("column does not exist"),
        asyncpg.InvalidTextRepresentationError("invalid input syntax for type uuid"),
        asyncpg.exceptions._base.DataError("invalid input for query argument $1"),
    ],
    ids=lambda error: type(error).__name__,
)
def test_not_an_outage(error):
    assert not is_outage(error)
