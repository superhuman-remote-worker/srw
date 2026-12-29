"""D10. The stored policy, a draft's listing and the live call boundary."""

import asyncio
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID

import pytest
from fastapi import HTTPException
from pydantic import ValidationError

from agent.tools.mcp import MCPManager
from agent.tools.mcp import policy
from agent.tools.mcp.binding import LiveBinding
from orchestrator.database.postgres import DatasourcePolicyConflictError
from orchestrator.schemas.datasources import (
    DatasourceCreate,
    DatasourceUpdate,
    McpCatalogRequest,
)
from orchestrator.services.connector_drivers.mcp_client import (
    check_catalog_text,
    mcp_headers,
)
from orchestrator.services.mcp_catalog import discover
from orchestrator.services.mcp_policy import bind_selection, current_selection
from shared.mcp_selection import checked_selection, list_catalog, IncompleteCatalog
from tests import test_manifest_connectors_real_postgres as real
from tests import test_execute_prepared_layout as worker
from tests.test_mcp_datasource_api import _route_deps
from tests.test_mcp_manager import _echo_server, _http_ds

database = real.database
postgres_url = real.postgres_url


def selected(*names, revision=1):
    return {"mode": "selected", "names": list(names), "revision": revision}


@pytest.mark.parametrize(
    "bad",
    [
        None,
        {},
        selected(" "),
        selected("A", "A"),
        selected("*"),
        selected("a?"),
        selected(1),
        selected("name", revision=True),
        {"mode": "all", "names": ["write"], "revision": 2},
    ],
)
def test_bad_policy_is_never_an_implicit_reset(bad):
    with pytest.raises(ValidationError):
        DatasourceUpdate(tool_selection=bad)
    with pytest.raises(ValidationError):
        DatasourceCreate(type="mcp", name="A", tool_selection=bad)


def test_sort_and_lease_limit():
    assert checked_selection(selected("z", "A", "a")) == selected("A", "a", "z")
    with pytest.raises(ValueError):
        checked_selection(selected(*(str(i).zfill(128) for i in range(500))))


@pytest.mark.asyncio
async def test_connector_separate_revisions_preserve_or_conflict(database):
    db = database
    owner = await real._user(db, "editor")
    created = await db.create_datasource(
        name="Server",
        ds_type="mcp",
        created_by=owner,
        connection_url="https://example.invalid/mcp",
        config={"server_questions": "decline"},
        tool_selection={"mode": "selected", "names": ["echo"]},
    )
    cid = str(created["id"])
    assert created["tool_selection"] == selected("echo")
    assert await db.update_datasource(cid, config={"server_questions": "accept"})
    assert (await db.get_datasource(cid))["tool_selection"] == selected("echo")

    async def write(names):
        return await db.update_datasource(cid, tool_selection=selected(*names))

    results = await asyncio.gather(write([]), write(["add"]), return_exceptions=True)
    assert results.count(True) == 1
    assert sum(isinstance(r, DatasourcePolicyConflictError) for r in results) == 1
    ds = await db.get_datasource(cid)
    assert ds["tool_selection"]["revision"] == 2
    assert ds["policy_revision"] == created["policy_revision"]
    with pytest.raises(DatasourcePolicyConflictError):
        await db.update_datasource_with_policy(
            cid,
            expected_policy_revision=ds["policy_revision"],
            name="stale",
            tool_selection=selected("echo"),
        )
    assert (await db.get_datasource(cid))["name"] == "Server"
    updated = await db.update_datasource_with_policy(
        cid,
        expected_policy_revision=ds["policy_revision"],
        auto_attach=True,
        tool_selection={"mode": "all", "names": [], "revision": 2},
    )
    expected = {"mode": "all", "names": [], "revision": 3}
    assert updated["tool_selection"] == expected
    assert (await real._resource(db, cid))["document"]["spec"][
        "toolSelection"
    ] == expected
    row = (await db.resolve_datasources_for_thread([cid], []))[0]
    assert (
        row["tool_selection"] == expected and row["selection_expires_at"] > time.time()
    )
    assert row["config"] == {"server_questions": "accept"}
    await db.execute("DELETE FROM mcp_tool_selections WHERE connector_id=$1", UUID(cid))
    assert (await db.get_datasource(cid))["tool_selection"] is None


@pytest.mark.asyncio
async def test_refresh_requires_current_job_and_link(database):
    db = database
    owner = await real._user(db, "editor")
    cid = await real._raw_row(db, "Server", "mcp", owner=owner)
    agent = await db.fetchval(
        "INSERT INTO agents(config_name,hostname) VALUES('test','worker') RETURNING id"
    )
    job = await db.fetchval(
        "INSERT INTO jobs(description,status,assigned_agent_id) VALUES('a','processing',$1) RETURNING id",
        agent,
    )
    await db.execute(
        "INSERT INTO job_datasources(job_id,datasource_id) VALUES($1,$2)",
        job,
        UUID(cid),
    )
    entry = {"datasource_id": cid, "tool_selection": selected()}
    bind_selection([entry], kind="job", execution=job, agent=agent)
    binding = entry["selection_handle"]
    assert (await current_selection(db, binding))["tool_selection"]["mode"] == "all"
    wrong = dict(entry)
    bind_selection([wrong], kind="job", execution=job, agent="other")
    with pytest.raises(HTTPException):
        await current_selection(db, wrong["selection_handle"])
    await db.execute("DELETE FROM job_datasources WHERE job_id=$1", job)
    with pytest.raises(HTTPException):
        await current_selection(db, binding)


@pytest.mark.asyncio
async def test_empty_cursor_repetition_duplicates_and_cap():
    def page(cursor, name):
        return SimpleNamespace(next_cursor=cursor, tools=[SimpleNamespace(name=name)])

    async def walk(*pages):
        client = SimpleNamespace(list_tools=AsyncMock(side_effect=pages))
        return [t.name for t in await list_catalog(client, max_pages=2)]

    assert await walk(page("", "A"), page(None, "B")) == ["A", "B"]
    for end in (page("", "B"), page(None, "A"), page("next", "B")):
        with pytest.raises(IncompleteCatalog):
            await walk(page("", "A"), end)


@pytest.mark.asyncio
@pytest.mark.parametrize("answer", ["first page again", "invalid cursor"])
async def test_an_empty_cursor_that_means_the_end_ends_the_list(answer):
    """Some servers send ``nextCursor: ""`` with their last page."""
    from mcp.shared.exceptions import MCPError

    first = SimpleNamespace(next_cursor="", tools=[SimpleNamespace(name="A")])
    second = (
        first
        if answer == "first page again"
        else MCPError(code=-32602, message="Invalid cursor")
    )
    client = SimpleNamespace(list_tools=AsyncMock(side_effect=[first, second]))
    assert [t.name for t in await list_catalog(client)] == ["A"]


@pytest.mark.parametrize(
    "url,credentials,text",
    [
        # A toolset header, as GitHub's server takes it.
        (
            "https://example.invalid/mcp",
            {"auth": {"type": "headers", "headers": {"X-MCP-Toolsets": "issues"}}},
            "list_issues",
        ),
        (
            "https://example.invalid/mcp?read_only=true",
            {},
            "Returns true when the row exists",
        ),
    ],
)
def test_a_setting_in_a_header_or_the_url_is_no_secret(url, credentials, text):
    check_catalog_text([text], url, credentials, mcp_headers(credentials))


@pytest.mark.parametrize(
    "url,auth",
    [
        ("https://example.invalid/mcp", {"type": "bearer", "token": "abc123"}),
        (
            "https://example.invalid/mcp",
            {"type": "headers", "headers": {"authorization": "Basic abc123"}},
        ),
        (
            "https://example.invalid/mcp",
            {"type": "headers", "headers": {"X-API-Key": "abc123" * 5}},
        ),
        ("https://example.invalid/mcp?key=" + "abc123" * 5, {}),
    ],
)
def test_a_credential_in_the_list_is_refused(url, auth):
    credentials = {"auth": auth}
    with pytest.raises(ValueError):
        check_catalog_text(
            ["your key is " + "abc123" * 5], url, credentials, mcp_headers(credentials)
        )


async def _listed_manager(tmp_path, monkeypatch, port):
    """A connected manager whose last listing is old enough for a new one."""

    policy_row = {"mode": "all", "names": [], "revision": 1}

    async def read(handle):
        return {
            "tool_selection": dict(policy_row),
            "selection_expires_at": time.time() + 30,
        }

    monkeypatch.setattr(policy, "read_selection", read)
    manager = MCPManager(
        [dict(_http_ds(port), **await read("proof"), selection_handle="proof")]
    )
    await manager.connect_all()
    handle = manager._handles[0]
    assert len(handle.tools) == 2
    handle.listed_at -= 60
    return manager, handle, policy_row


def _server_tools(manager):
    return [t for t in manager.get_langchain_tools() if t.name.startswith("mcp__")]


@pytest.mark.asyncio
async def test_a_session_that_died_between_two_calls_is_opened_again(
    tmp_path, monkeypatch
):
    """The tools of a dead session leave the binding, so no call would find the
    session dead. The listing itself has to reconnect it."""
    async with _echo_server(tmp_path) as (_, port):
        manager, handle, _ = await _listed_manager(tmp_path, monkeypatch, port)
        try:
            dead = handle.session
            monkeypatch.setattr(
                dead, "list_tools", AsyncMock(side_effect=ConnectionError("gone"))
            )
            await manager.refresh_tools()
            assert handle.session is not dead and handle.status == "connected"
            assert len(_server_tools(manager)) == 2
        finally:
            await manager.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["server error", "changed while listing"])
async def test_a_live_server_that_fails_one_listing_keeps_its_tools(
    tmp_path, monkeypatch, failure
):
    from mcp.shared.exceptions import MCPError

    error = (
        MCPError(code=-32603, message="busy")
        if failure == "server error"
        else IncompleteCatalog("Tool list changed during discovery")
    )
    async with _echo_server(tmp_path) as (_, port):
        manager, handle, row = await _listed_manager(tmp_path, monkeypatch, port)
        try:
            session = handle.session
            with monkeypatch.context() as patch:
                patch.setattr(session, "list_tools", AsyncMock(side_effect=error))
                await manager.refresh_tools()
                assert handle.session is session
                assert len(_server_tools(manager)) == 2
                # A new selection needs a new list: nothing is kept for it.
                row["revision"] = 2
                await manager.refresh_tools()
                assert _server_tools(manager) == []
            await manager.refresh_tools()
            assert len(_server_tools(manager)) == 2
        finally:
            await manager.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "transport,server,path",
    [("http", "streamable-http", "/mcp"), ("sse", "sse", "/sse")],
)
async def test_authorized_draft_never_writes(
    tmp_path, monkeypatch, transport, server, path
):
    monkeypatch.setenv("MCP_DATASOURCES_ENABLED", "yes")
    deps = _route_deps().operations
    auth = AsyncMock(return_value=({"id": "editor"}, None))
    async with _echo_server(tmp_path, server) as (_, port):
        body = McpCatalogRequest(**_http_ds(port, transport=transport, path=path))
        result = await discover(body, auth, deps)
    assert result["complete"] and {t["name"] for t in result["tools"]} == {
        "echo",
        "add",
    }
    assert auth.await_count == 2
    deps.store.create_datasource.assert_not_called()


@pytest.mark.asyncio
async def test_model_and_execution_revoke_then_readd(tmp_path, monkeypatch):
    state = {
        "tool_selection": selected("echo"),
        "selection_expires_at": time.time() + 30,
    }

    async def read(handle):
        assert handle == "proof"
        return state

    monkeypatch.setattr(policy, "read_selection", read)
    async with _echo_server(tmp_path) as (_, port):
        ds = dict(_http_ds(port), **state, selection_handle="proof")
        manager = MCPManager([ds])
        await manager.connect_all()
        try:

            def rebuild():
                tools = [
                    t
                    for t in manager.get_langchain_tools()
                    if t.name.startswith("mcp__")
                ]
                return [t.name for t in tools], tools

            live = LiveBinding(manager, rebuild, *rebuild())
            ctx = SimpleNamespace(clear_last_request=lambda: None)
            names, tools = await live.refresh(ctx)
            assert names == ["mcp__echo_server__echo"]
            pending = tools[0]
            assert "echo: yes" in await pending.coroutine(text="yes")
            state["tool_selection"] = selected(revision=2)
            assert (await live.refresh(ctx))[0] == []
            assert ds["_mcp_tools"] == []
            state["tool_selection"] = selected("echo", "add", revision=3)
            assert "selection changed" in await pending.coroutine(text="late")
            names, tools = await live.refresh(ctx)
            assert sorted(names) == ["mcp__echo_server__add", "mcp__echo_server__echo"]
            assert "echo: new" in await next(
                t for t in tools if t.name.endswith("__echo")
            ).coroutine(text="new")
            state["selection_expires_at"] = time.time() - 1
            assert (await live.refresh(ctx))[0] == []
        finally:
            await manager.aclose()
            from agent.tools.registry import register_mcp_tools

            register_mcp_tools(None)


@pytest.mark.asyncio
async def test_managed_catalog_credentials_and_cleanup(database, monkeypatch):
    from tests import test_managed_mcp_driver as managed
    from orchestrator.services import mcp_catalog
    from orchestrator.services.connector_service_hosting import PodState
    from orchestrator.services.connector_lease_exchange import ConnectorLeaseExchange
    from base64 import b64decode

    db = database
    editor = await real._user(db, "editor")
    runtime = SimpleNamespace(
        launch=AsyncMock(return_value="uid"),
        observe=AsyncMock(return_value=PodState("Running", uid="uid", ready=True)),
        remove=AsyncMock(),
    )
    settings = SimpleNamespace(
        cluster_problem=lambda address: None,
        max_installation=5,
        launch_policy=lambda address: managed.POLICY,
    )
    host = SimpleNamespace(
        store=db,
        runtime=runtime,
        settings=settings,
        _exchange_address=AsyncMock(return_value="address"),
        _pin=AsyncMock(return_value=managed.PINS),
    )
    image = SimpleNamespace(
        reference=managed.GITEA_IMAGE,
        digest=managed.DIGEST,
        entrypoint=[],
        cmd=["/app/gitea-mcp"],
    )
    monkeypatch.setattr(
        mcp_catalog, "resolve_driver_image", AsyncMock(return_value=image)
    )
    monkeypatch.setattr(mcp_catalog, "check_moved_image", AsyncMock(return_value=None))
    exchange = ConnectorLeaseExchange(store=db, drivers={})
    row = {"config": managed.CONFIG, "credentials": {"token": managed.TOKEN}}
    with pytest.raises(asyncio.CancelledError):
        async with mcp_catalog.managed_catalog(host, managed._gitea(), row, editor) as (
            url,
            transport,
            headers,
        ):
            plan = runtime.launch.await_args.args[0]
            assert plan.service["metadata"]["name"] in url and transport == "http"
            assert len(plan.network_policy["spec"]["ingress"][0]["from"]) == 1
            assert managed.TOKEN.encode() not in b64decode(
                plan.secret["data"]["request.json"]
            )
            auth = dict(
                identity_token=b64decode(plan.secret["data"]["identity"]).decode(),
                lease_token=headers["Authorization"][7:],
            )
            assert (await exchange.introspect(**auth)).status == 403
            auth["request"] = SimpleNamespace(headers={"X-SRW-MCP-Selection": "1"})
            assert (await exchange.introspect(**auth)).body["access"] == "Catalog"
            assert (await exchange.exchange(**auth, operation="read")).body[
                "credential"
            ] == managed.TOKEN
            assert (await exchange.exchange(**auth, operation="write")).status == 403
            raise asyncio.CancelledError
    runtime.remove.assert_awaited_once()
    assert await db.fetchval("SELECT count(*) FROM mcp_catalog_grants") == 0


@pytest.mark.asyncio
async def test_changed_during_listing_and_out_of_order_refresh():
    from shared.mcp_sdk import CatalogChanges
    from mcp import types

    handler = CatalogChanges()

    async def page(**kwargs):
        await handler(
            types.ToolListChangedNotification(method="notifications/tools/list_changed")
        )
        return SimpleNamespace(next_cursor=None, tools=[])

    with pytest.raises(IncompleteCatalog):
        await list_catalog(SimpleNamespace(message_handler=handler, list_tools=page))
    data = {
        "tool_selection": selected("test"),
        "selection_expires_at": time.time() + 30,
    }
    selection = policy.Selection(data)
    assert selection.allows("test")
    selection.invalidate(3)
    assert not selection.allows("test")
    assert not selection.accept(data, time.monotonic())
    assert selection.accept(
        dict(data, tool_selection=selected("test", revision=3)), time.monotonic()
    )
    assert selection.allows("test")


@pytest.mark.asyncio
@pytest.mark.parametrize("lane", ["pinned", "stateless"])
async def test_session_binding_follows_only_current_runtime(database, lane):
    import json
    from uuid import uuid4
    from orchestrator.services.agent_datasource_payload import (
        DatasourcePayloadDependencies,
        build_datasources_payload,
    )
    from orchestrator.services.connector_drivers import builtin_connector_drivers
    import logging

    db = database
    owner = await real._user(db, "editor")
    cid = await real._raw_row(db, "Server", "mcp", owner=owner)
    rows = await db.resolve_datasources_for_thread([cid], [])
    payload = build_datasources_payload(
        rows,
        dependencies=DatasourcePayloadDependencies(
            logger=logging.getLogger(__name__),
            mcp_datasources_enabled=lambda: True,
            connector_drivers=builtin_connector_drivers(),
            workspace_ssh_known_hosts=lambda: "",
        ),
    )
    assert payload[0]["tool_selection"] == {"mode": "all", "names": [], "revision": 1}
    thread, generation, attach = uuid4(), uuid4(), uuid4()
    agent = await db.fetchval(
        "INSERT INTO agents(config_name,hostname) VALUES('test','worker') RETURNING id"
    )
    async with db.acquire() as conn, conn.transaction():
        await conn.execute(
            """INSERT INTO threads(id,status,metadata,execution_lane,runtime_generation,runtime_attach_token,agent_id)
        VALUES($1,'active',$2::jsonb,$3,$4,$5,$6)""",
            thread,
            json.dumps({"datasource_ids": [str(cid)]}),
            lane,
            generation,
            attach if lane == "pinned" else None,
            agent if lane == "pinned" else None,
        )
        if lane == "pinned":
            await conn.execute(
                "UPDATE agents SET thread_id=$1 WHERE id=$2", thread, agent
            )
    if lane == "stateless":
        await db.execute(
            """INSERT INTO run_queue(unit_id,unit_kind,state,lease_token,leased_by,leased_until)
            VALUES($1,'session_turn','leased',9,'worker',now()+interval '60 seconds')""",
            thread,
        )
        bind_selection(
            payload, kind="thread", execution=thread, agent="worker", claim=9
        )
    else:
        bind_selection(
            payload,
            kind="thread",
            execution=thread,
            agent=agent,
            generation=generation,
            attach=attach,
        )
    binding = payload[0]["selection_handle"]
    assert (await current_selection(db, binding))["tool_selection"]["mode"] == "all"
    if lane == "stateless":
        await db.execute(
            "UPDATE run_queue SET leased_until=clock_timestamp() WHERE unit_id=$1",
            thread,
        )
    else:
        await db.execute(
            "UPDATE threads SET runtime_attach_token=$2 WHERE id=$1", thread, uuid4()
        )
    with pytest.raises(HTTPException):
        await current_selection(db, binding)


@pytest.mark.asyncio
async def test_commit_notification_invalidates_retained_aliases(database):
    db = database
    owner = await real._user(db, "editor")
    cid = await real._raw_row(db, "Server", "mcp", owner=owner)
    row = (await db.resolve_datasources_for_thread([cid], []))[0]
    manager = MCPManager(
        [
            dict(
                _http_ds(80),
                datasource_id=str(cid),
                tool_selection=row["tool_selection"],
                selection_expires_at=row["selection_expires_at"],
            )
        ]
    )
    selection = manager._handles[0].selection
    assert selection.allows("old")
    # Synchronize on the actual PostgreSQL subscription before committing.
    from contextlib import asynccontextmanager

    ready = asyncio.Event()

    @asynccontextmanager
    async def acquire():
        async with db.acquire() as conn:

            async def listen(channel, callback):
                await conn.add_listener(channel, callback)
                ready.set()

            yield SimpleNamespace(
                add_listener=listen,
                remove_listener=conn.remove_listener,
                is_closed=conn.is_closed,
            )

    manager.listen(SimpleNamespace(acquire=acquire))
    try:
        await asyncio.wait_for(ready.wait(), timeout=3)
        await db.update_datasource(cid, tool_selection=selected())
        async with asyncio.timeout(3):
            while selection.allows("old"):
                await asyncio.sleep(0.01)
        assert selection.minimum_revision == 2
    finally:
        await manager.aclose()


@pytest.mark.asyncio
async def test_session_shares_control_listener_and_leaves_one_query_slot(
    database, monkeypatch
):
    from agent.api import persistent_app as app
    from agent.database.postgres_db import PostgresDB
    from agent.tools.mcp.binding import install

    owner = await real._user(database, "listener")
    cid = await real._raw_row(database, "Server", "mcp", owner=owner)
    row = (await database.resolve_datasources_for_thread([cid], []))[0]
    manager = MCPManager(
        [
            dict(
                _http_ds(80),
                datasource_id=str(cid),
                tool_selection=row["tool_selection"],
                selection_expires_at=row["selection_expires_at"],
            )
        ]
    )
    pool = PostgresDB(database._connection_string, min_connections=1, max_connections=3)
    await pool.connect()
    ctx = SimpleNamespace(connection_for=lambda name: manager, postgres_db=pool)
    monkeypatch.setattr(app, "_session", SimpleNamespace(tool_context=ctx))
    install(ctx, lambda: None, object(), [])
    stop, ready = asyncio.Event(), asyncio.Event()

    async def drain(**kwargs):
        ready.set()

    monkeypatch.setattr(app, "_drain_thread_controls", drain)
    watcher = asyncio.create_task(
        app._control_watcher_loop(
            postgres_conn=pool, thread_id="one", stop=stop, lease_token=1, agent_id=None
        )
    )
    try:
        async with asyncio.timeout(5), pool.acquire() as interrupts:
            await interrupts.add_listener("thread_interrupt_requests", drain)
            try:
                await ready.wait()
                async with pool.acquire() as query:
                    assert await query.fetchval("SELECT 1") == 1
                await database.update_datasource(cid, tool_selection=selected())
                while manager._handles[0].selection.allows("old"):
                    await asyncio.sleep(0.01)
                assert manager._handles[0].selection.minimum_revision == 2
            finally:
                await interrupts.remove_listener("thread_interrupt_requests", drain)
    finally:
        stop.set()
        await manager.aclose()
        await watcher
        await pool.close()


# Use the actual graph request paths with capturing providers, including
# the child runtime (which shares the session graph and manager).

env = worker.env


@pytest.mark.asyncio
async def test_job_then_child_rebuild_provider_requests_on_change(
    env, tmp_path, monkeypatch
):
    from tests import test_persistent_graph as session
    from agent.tools.registry import register_mcp_tools
    from unittest.mock import MagicMock
    from langchain_core.messages import SystemMessage, HumanMessage
    from shared.mcp_selection import provider_selection_guard, check_tool_request
    import httpx

    state = {
        "tool_selection": selected("echo"),
        "selection_expires_at": time.time() + 30,
    }
    monkeypatch.setattr(policy, "read_selection", AsyncMock(return_value=state))
    async with _echo_server(tmp_path) as (_, port):
        manager = MCPManager([dict(_http_ds(port), **state, selection_handle="proof")])
        await manager.connect_all()
        try:

            def model():
                tools = [
                    t
                    for t in manager.get_langchain_tools()
                    if t.name.startswith("mcp__")
                ]
                client = worker.CapturingLLM()
                client.kwargs = {
                    "tools": [
                        {
                            "type": "function",
                            "function": {"name": t.name, "parameters": t.args_schema},
                        }
                        for t in tools
                    ]
                }
                return client, tools

            before, tools = model()
            ctx = env["ctx"]
            ctx.mcp_binding = LiveBinding(manager, model, before, tools)
            env["context"].clear_last_request = MagicMock()
            node = worker._make_node(env, before)
            await worker._run(node, worker._state())
            assert len(before.requests) == 1
            old_request = httpx.Request(
                "POST", "https://model.invalid", json=before.kwargs
            )
            check_tool_request(old_request)
            manager._handles[0].selection.invalidate(2)
            with pytest.raises(RuntimeError):
                check_tool_request(old_request)
            check_tool_request(
                httpx.Request(
                    "POST",
                    "https://model.invalid",
                    json={"messages": ["mcp__echo_server__echo"]},
                )
            )
            state["tool_selection"] = selected("add", revision=2)
            await worker._run(node, worker._state())
            after, now = ctx.mcp_binding.current
            assert len(before.requests) == 1 and len(after.requests) == 1
            assert [t.name for t in now] == ["mcp__echo_server__add"]
            env["context"].clear_last_request.assert_called_once()

            # An independently restricted child may use only the already
            # approved add tool. After removal it gets no MCP tool.
            child_ctx = worker.ToolContext(workspace_manager=env["workspace"])
            removed = worker.CapturingLLM()
            removed.kwargs = {}

            async def stream(request, **kwargs):
                yield await removed.ainvoke(request)

            removed.astream = stream
            child_ctx.mcp_binding = LiveBinding(
                manager, lambda: (removed, []), after, now
            )
            state["tool_selection"] = selected("echo", revision=3)
            await session._execute_turn(
                llm_with_tools=after,
                tool_map={t.name: t for t in now},
                context_manager=env["context"],
                messages=[SystemMessage(content="system"), HumanMessage(content="go")],
                callbacks=session._make_callbacks(),
                llm_timeout=30,
                auxiliary_llm=None,
                config=session._make_config(),
                tool_context=child_ctx,
            )
            assert len(removed.requests) == 1 and len(after.requests) == 1
        finally:
            provider_selection_guard.set(None)
            await manager.aclose()
            register_mcp_tools(None)


@pytest.mark.asyncio
async def test_catalog_binds_to_editor_and_credential_target(monkeypatch):
    from shared import mcp_sdk

    monkeypatch.setenv("MCP_DATASOURCES_ENABLED", "true")
    server = AsyncMock()
    server.list_tools.return_value = SimpleNamespace(
        next_cursor=None,
        tools=[
            SimpleNamespace(
                name="read", description="saved-private-token", annotations=None
            )
        ],
    )
    start = AsyncMock(return_value=server)
    monkeypatch.setattr(mcp_sdk, "open_client", start)
    saved = {
        "id": "31293c2b-b28b-492a-99a9-41146371c770",
        "type": "mcp",
        "connection_url": "https://original.invalid/mcp",
        "credentials": {
            "transport": "http",
            "auth": {"type": "bearer", "token": "saved-private-token"},
        },
    }
    editor = {"id": "editor"}
    auth = AsyncMock(return_value=(editor, saved))
    deps = _route_deps().operations
    body = McpCatalogRequest(type="mcp", datasource_id=saved["id"])
    other = body.model_copy(update={"connection_url": "https://changed.invalid/mcp"})
    with pytest.raises(HTTPException) as refused:
        await discover(other, auth, deps)
    assert "saved-private-token" not in str(refused.value)
    start.assert_not_called()
    # Even a server reflecting the saved credential must not reveal it to the editor.
    assert await discover(body, auth, deps) == {
        "complete": False,
        "managed": False,
        "tools": [],
    }
    assert start.await_args.kwargs["headers"] == {
        "Authorization": "Bearer saved-private-token"
    }
    server.list_tools.return_value.tools[0].description = "Read a document"
    auth.side_effect = [(editor, saved), HTTPException(403, "Edit authority lost")]
    with pytest.raises(HTTPException) as lost:
        await discover(body, auth, deps)
    assert lost.value.status_code == 403


@pytest.mark.asyncio
async def test_managed_draft_labels_credential_visible_tools(monkeypatch):
    from contextlib import asynccontextmanager
    from dataclasses import replace
    from tests import test_managed_mcp_driver as managed
    from orchestrator.services.connector_drivers import builtin_connector_drivers
    from orchestrator.services import mcp_catalog
    from shared import mcp_sdk

    deps = replace(
        _route_deps().operations,
        connector_drivers=builtin_connector_drivers(
            managed_mcp_images={"srw.gitea-mcp/v1": managed.GITEA_IMAGE}
        ),
    )

    @asynccontextmanager
    async def launch(host, driver, row, editor):
        assert editor == "editor" and row["credentials"] == {"token": managed.TOKEN}
        yield "http://draft.invalid/mcp", "http", {}

    monkeypatch.setattr(mcp_catalog, "managed_catalog", launch)
    client = AsyncMock()
    client.list_tools.return_value = SimpleNamespace(
        next_cursor=None,
        tools=[
            SimpleNamespace(name=name, description=name, annotations=None)
            for name in ("get_me", "create_repo")
        ],
    )
    monkeypatch.setattr(mcp_sdk, "open_client", AsyncMock(return_value=client))
    body = McpCatalogRequest(
        type="gitea_mcp",
        config={"url": "https://g.example", "access": "ReadOnly"},
        credentials={"token": managed.TOKEN},
    )
    result = await discover(
        body, AsyncMock(return_value=({"id": "editor"}, None)), deps
    )
    assert result["complete"] and result["managed"]
    assert [(t["name"], t["blocked"]) for t in result["tools"]] == [
        ("get_me", False),
        ("create_repo", True),
    ]
    client.call_tool.assert_not_called()


def test_stale_clients_refused_and_out_of_budget_responses_discarded():
    from orchestrator.services.job_control_delivery import _harness_refusal
    from orchestrator.services.mcp_policy import CAPABILITY

    start = SimpleNamespace(datasources=[{"tool_selection": selected()}])
    assert _harness_refusal({}, start)
    assert not _harness_refusal({CAPABILITY: True}, start)
    expired = policy.Selection({"selection_handle": "test"})
    assert not expired.accept(
        {"tool_selection": selected("ok"), "selection_expires_at": time.time() + 30},
        time.monotonic() - 31,
    )
    assert not expired.allows("ok")
