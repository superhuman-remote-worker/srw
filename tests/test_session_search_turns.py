"""Whose turn it is to search: over real connections, with a store that waits.

The Cockpit drops a request whenever the text in its field changes. The server
reads that only when it asks, so a dropped search must give up its place in the
line instead of being run for nobody while others wait.
"""

import asyncio
import contextlib
import socket
from unittest.mock import AsyncMock, patch

import httpx
import pytest
import uvicorn

from orchestrator.routers import session_search as route
from orchestrator.security import auth
from orchestrator.security.csrf import CSRFMiddleware
from orchestrator.services import session_search
from tests._mounted_router import mount_router

ANN = {"id": "ann", "is_admin": True, "is_approved": True}


class Store:
    """Answers a search when the test says so."""

    def __init__(self):
        self.started: list[str] = []
        self.go = asyncio.Event()

    async def search_sessions(self, _user, words, **_):
        self.started.append(words[0])
        await self.go.wait()
        return []


@pytest.fixture(autouse=True)
def slots(monkeypatch):
    fresh = {"mine": asyncio.Semaphore(2), "others": asyncio.Semaphore(1)}
    monkeypatch.setattr(session_search, "_SLOTS", fresh)
    return fresh


@contextlib.asynccontextmanager
async def serving(store):
    app = mount_router(
        route.router,
        factories={
            "session_search_dependencies_factory": lambda: (
                route.SessionSearchRouteDependencies(
                    store=store,
                    search=session_search.SessionSearchDependencies(store=store),
                )
            )
        },
    )
    app.add_middleware(CSRFMiddleware)
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    server = uvicorn.Server(uvicorn.Config(app, log_level="error", lifespan="off"))
    running = asyncio.create_task(server.serve(sockets=[listener]))
    url = f"http://127.0.0.1:{listener.getsockname()[1]}"
    try:
        with patch.object(auth, "get_current_user", AsyncMock(return_value=ANN)):
            async with httpx.AsyncClient(base_url=url, timeout=10) as client:
                yield client
    finally:
        store.go.set()
        server.should_exit = True
        await running
        listener.close()


async def until(what):
    async with asyncio.timeout(5):
        while not what():
            await asyncio.sleep(0.01)


def ask(client, query, scope="others"):
    return asyncio.create_task(
        client.post("/api/sessions/search", json={"query": query, "scope": scope})
    )


@pytest.mark.asyncio
async def test_a_search_nobody_waits_for_is_not_run(slots):
    store = Store()
    async with serving(store) as client:
        first = ask(client, "first")
        await until(lambda: store.started)
        dropped = [ask(client, f"dropped{n}") for n in range(3)]
        await until(lambda: len(slots["others"]._waiters or ()) == 3)
        for request in dropped:
            request.cancel()
        await asyncio.gather(*dropped, return_exceptions=True)
        last = ask(client, "last")
        await until(lambda: len(slots["others"]._waiters or ()) == 4)
        store.go.set()
        assert [(await r).status_code for r in (first, last)] == [200, 200]
    assert store.started == ["first", "last"]
    assert not slots["others"].locked()


@pytest.mark.asyncio
async def test_the_wait_for_a_turn_ends_too(monkeypatch, slots):
    monkeypatch.setattr(session_search, "STATEMENT_TIMEOUT_MS", 100)
    store = Store()
    async with serving(store) as client:
        first = ask(client, "first")
        await until(lambda: store.started)
        second = await ask(client, "second")
        assert second.status_code == 503
        assert second.json()["detail"]["code"] == "session_search_too_slow"
        # Its own searches have places of their own.
        mine = ask(client, "mine", "mine")
        await until(lambda: store.started == ["first", "mine"])
        store.go.set()
        assert {(await first).status_code, (await mine).status_code} == {200}
    assert not slots["others"].locked()


@pytest.mark.asyncio
async def test_a_search_that_fails_gives_its_place_back(slots):
    class Broken:
        async def search_sessions(self, *_, **__):
            raise RuntimeError("no database")

    dependencies = session_search.SessionSearchDependencies(store=Broken())
    for _ in range(3):
        with pytest.raises(RuntimeError):
            await session_search.search_sessions(
                ANN, query="x", scope="others", dependencies=dependencies
            )
    assert not slots["others"].locked()
