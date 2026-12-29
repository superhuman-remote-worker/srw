"""Execution configuration is transactional, immutable and adapter-specific."""

from tests import _b09_control_seams as control_seams

import asyncio
from contextlib import asynccontextmanager
from copy import deepcopy
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

from fastapi import HTTPException
import pytest

from orchestrator.database.postgres import PostgresDB
from orchestrator.services import manifest_execution_snapshot as snapshots
from orchestrator.services.manifest_store import ManifestStore
from shared.manifests import validate_documents
from orchestrator.application import controls as controls_composition
from orchestrator.services import config_resolver as config_resolver_module
from orchestrator.services import deployment_gates as deployment_gates_module
from orchestrator.services import grant_enforcement as grant_enforcement_module
from orchestrator.services import (
    job_datasource_selection as job_datasource_selection_module,
)
from orchestrator.services import (
    job_dispatch_credentials as job_dispatch_credentials_module,
)
from orchestrator.services import job_start_bundle as job_start_bundle_module
from orchestrator.services import (
    job_workspace_authority as job_workspace_authority_module,
)
from orchestrator.services import job_workspace_runtime as job_workspace_runtime_module
from orchestrator.services import (
    managed_repository_authority as managed_repository_authority_module,
)
from orchestrator.services import runtime_actor as runtime_actor_module
from orchestrator.services import workspace_tier_policy as workspace_tier_policy_module
import httpx

from tests._shipped_expert_catalog import (
    authored_runtime_config,
    serve_shipped_catalog,
    shipped_catalog,
)

# Predates restricted models: grants resolve as an admin's (checks nothing).
pytestmark = pytest.mark.usefixtures("admin_model_grants")


USER = "11111111-1111-4111-8111-111111111111"
WORK = "22222222-2222-4222-8222-222222222222"


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["Job", "Session"])
@pytest.mark.parametrize(
    "change",
    [
        {"image": "example.invalid/other:1"},
        {"command": ["custom-launch"]},
        {"args": []},
        {"env": {}},
        {"resources": {}},
        {"probes": {}},
        {"config": None},
        {"config": {"unknown_private_option": True}},
    ],
)
async def test_existing_callers_reject_unhonored_canonical_srw_launch(kind, change):
    """A compatibility request cannot silently replace the selected image/config."""
    runtime = {"image": "installed:1", "adapter": "srw/v1", **change}
    # No defaults, grants or resolver collaborators are available: refusal must
    # happen before any private resolution or insertion starts.
    db = SimpleNamespace(manifest_runtime_image="installed:1")
    with pytest.raises(HTTPException) as denied:
        await snapshots.prepare_srw_snapshot(
            db,
            work_kind=kind,
            work_id=WORK,
            owner_id=USER,
            project_ids=[],
            config_name="worker_base" if kind == "Job" else "session_base",
            expert_id=None,
            expert_row={
                "harness_adapter": "srw/v1",
                "manifest": {"spec": {"runtime": runtime}},
            },
            config_override={},
            description="Launch parity check",
            datasource_ids=[],
            policy_revisions={},
        )
    assert denied.value.status_code == 422


class Connection:
    def __init__(self):
        self.execution = None
        self.revisions = []
        self.in_transaction = False
        self.jobs = []
        self.catalog_locks = 0

    @asynccontextmanager
    async def transaction(self):
        before = deepcopy((self.execution, self.revisions, self.jobs))
        self.in_transaction = True
        try:
            yield
        except BaseException:
            self.execution, self.revisions, self.jobs = before
            raise
        finally:
            self.in_transaction = False

    async def fetchrow(self, query, *args):
        if "INSERT INTO srw_execution_specs(" in query:
            assert self.in_transaction
            if self.execution:
                return None
            self.execution = dict(
                id=uuid4(),
                resource_id=args[0],
                resource_version=args[1],
                work_kind=args[2],
                work_id=args[3],
                owner_id=args[4],
                project_ids=args[5],
                document=json.loads(args[6]),
                resolved=json.loads(args[7]),
                revision=args[8],
                dependencies=json.loads(args[9]),
                harness_adapter=args[10],
                generation=1,
            )
            return deepcopy(self.execution)
        if "UPDATE srw_execution_specs SET" in query:
            assert self.in_transaction
            self.execution.update(
                document=json.loads(args[1]),
                resolved=json.loads(args[2]),
                dependencies=json.loads(args[3]),
                revision=args[4],
                project_ids=args[5],
                generation=self.execution["generation"] + 1,
            )
            return deepcopy(self.execution)
        if "FROM srw_execution_specs" in query:
            return deepcopy(self.execution)
        if "INSERT INTO jobs" in query:
            assert self.in_transaction
            row = {"id": args[22], "status": args[5]}
            self.jobs.append(row)
            return row
        if "INSERT INTO threads" in query:
            assert self.in_transaction
            row = {"id": uuid4(), "metadata": json.loads(args[6])}
            self.jobs.append(row)
            return row
        raise AssertionError(query)

    async def execute(self, query, *args):
        if "pg_advisory_xact_lock" in query and "srw-resource-catalog" in query:
            assert self.in_transaction
            self.catalog_locks += 1
            return "SELECT 1"
        if "INSERT INTO srw_execution_spec_revisions" in query:
            assert self.in_transaction
            self.revisions.append(deepcopy(args))
            return "INSERT 0 1"
        raise AssertionError(query)


def database(connection):
    db = PostgresDB.__new__(PostgresDB)

    class Pool:
        @asynccontextmanager
        async def acquire(self):
            yield connection

    db._pool = Pool()
    return db


def native_document(private):
    return {
        "apiVersion": "srw/v1alpha1",
        "kind": "Job",
        "metadata": {
            "name": "ordinary-image",
            "scope": {"kind": "Account", "name": USER},
        },
        "spec": {
            "execution": {
                "expert": {
                    "inline": {
                        "runtime": {
                            "image": "example.invalid/plain@sha256:abc",
                            "config": private,
                        }
                    }
                },
                "workspace": None,
                "connectors": {},
            }
        },
    }


def prepared(private, *, adapter="generic"):
    document = native_document(private)
    return dict(
        document=document,
        resolved=deepcopy(document),
        dependencies=[],
        revision="sha256:one",
        harness_adapter=adapter,
    )


@pytest.mark.asyncio
async def test_native_capture_uses_active_connection_and_never_srw_parser(monkeypatch):
    connection = Connection()
    db = database(connection)
    render = AsyncMock(side_effect=AssertionError("generic config entered SRW"))
    monkeypatch.setattr(snapshots, "prepare_srw_snapshot", render)
    config = {
        "unrecognized_tool": None,
        "password": "literal-opaque-test-setting",
        "nested": [None, {}],
    }
    async with connection.transaction():
        result = await snapshots.capture_execution(
            db,
            connection,
            work_kind="Job",
            work_id=WORK,
            owner_id=USER,
            project_ids=[],
            execution_manifest=prepared(config),
        )
    render.assert_not_awaited()
    assert connection.catalog_locks == 1
    assert (
        result["resolved"]["spec"]["execution"]["expert"]["inline"]["runtime"]["config"]
        == config
    )
    assert len(connection.revisions) == 1


@pytest.mark.asyncio
async def test_job_snapshot_conflict_rolls_back_job_insert(monkeypatch):
    connection = Connection()
    db = database(connection)
    capture = AsyncMock(side_effect=HTTPException(409, "snapshot conflict"))
    monkeypatch.setattr(snapshots, "capture_execution", capture)
    with pytest.raises(HTTPException):
        await db.create_job(
            description="Task", job_id=WORK, execution_manifest=prepared({})
        )
    assert connection.jobs == []
    assert connection.catalog_locks == 1
    args, kwargs = capture.await_args
    assert args == (db, connection)
    assert kwargs["work_id"] == WORK
    assert kwargs["execution_manifest"]["harness_adapter"] == "generic"


@pytest.mark.asyncio
async def test_thread_snapshot_captures_complete_initial_metadata_in_insert_transaction(
    monkeypatch,
):
    connection = Connection()
    db = database(connection)

    async def capture(*args, **kwargs):
        assert args == (db, connection)
        assert connection.in_transaction
        assert kwargs["expert_id"] == WORK
        assert kwargs["config_override"]["llm"] == {"model": "chosen"}
        assert (
            kwargs["config_override"]["interactive"]["permission_mode"] == "read_only"
        )
        return {}

    monkeypatch.setattr(snapshots, "capture_execution", capture)
    thread_id = await db.create_thread(
        initial_metadata={
            "expert_id": WORK,
            "config_override": {"llm": {"model": "chosen"}},
        }
    )
    assert str(connection.jobs[0]["id"]) == thread_id
    assert connection.jobs[0]["metadata"]["expert_id"] == WORK
    assert connection.catalog_locks == 1


@pytest.mark.asyncio
async def test_job_insert_forwards_an_inline_expert_to_its_snapshot(monkeypatch):
    connection = Connection()
    db = database(connection)
    capture = AsyncMock(side_effect=HTTPException(409, "stop after capture"))
    monkeypatch.setattr(snapshots, "capture_execution", capture)
    row = {"expert_type": "worker", "config": {"llm": {"model": "inline"}}}
    with pytest.raises(HTTPException):
        await db.create_job(description="Task", job_id=WORK, expert_row=row)
    kwargs = capture.await_args.kwargs
    assert kwargs["expert_row"] == row and kwargs["expert_row"] is not row
    assert kwargs["expert_id"] is None
    assert connection.jobs == []


@pytest.mark.asyncio
async def test_thread_insert_forwards_an_inline_expert_to_its_snapshot(monkeypatch):
    connection = Connection()
    db = database(connection)
    row = {"expert_type": "session", "config": {"llm": {"model": "inline"}}}

    async def capture(*args, **kwargs):
        assert connection.in_transaction
        assert kwargs["expert_row"] == row
        assert kwargs["expert_id"] is None
        return {}

    monkeypatch.setattr(snapshots, "capture_execution", capture)
    await db.create_thread(
        initial_metadata={"expert_selection_source": "inline"}, expert_row=row
    )
    assert connection.jobs[0]["metadata"]["expert_selection_source"] == "inline"


@pytest.mark.asyncio
async def test_existing_job_spec_cannot_be_replaced_or_reowned():
    connection = Connection()
    store = ManifestStore(database(connection))
    kwargs = dict(
        work_kind="Job",
        work_id=WORK,
        owner_id=USER,
        project_ids=[],
        conn=connection,
        **prepared({"x": None}),
    )
    async with connection.transaction():
        first = await store.freeze_execution(**kwargs)
        assert await store.freeze_execution(**kwargs) == first
        with pytest.raises(HTTPException):
            await store.freeze_execution(**{**kwargs, "owner_id": None})
        with pytest.raises(HTTPException):
            await store.freeze_execution(**{**kwargs, "resolved": native_document({})})
        with pytest.raises(HTTPException):
            await store.freeze_execution(
                **{**kwargs, "dependencies": [{"uid": WORK, "revision": "later"}]}
            )
    assert len(connection.revisions) == 1


@pytest.mark.asyncio
async def test_session_updates_preserve_previous_generation_and_reject_stale_writer():
    connection = Connection()
    store = ManifestStore(database(connection))
    async with connection.transaction():
        initial = await store.freeze_execution(
            work_kind="Session",
            work_id=WORK,
            owner_id=USER,
            project_ids=[],
            conn=connection,
            **prepared({"model": "first"}, adapter="srw/v1"),
        )
        updated = await store.update_session_execution(
            work_id=WORK,
            owner_id=USER,
            project_ids=[],
            conn=connection,
            expected_generation=1,
            **prepared({"model": "second"}, adapter="srw/v1"),
        )
        assert updated["generation"] == 2
        assert initial["generation"] == 1
        assert json.loads(connection.revisions[0][3]) == initial["resolved"]
        with pytest.raises(HTTPException):
            await store.update_session_execution(
                work_id=WORK,
                owner_id=USER,
                project_ids=[],
                conn=connection,
                expected_generation=1,
                **prepared({"model": "third"}, adapter="srw/v1"),
            )
    assert len(connection.revisions) == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("expert_config_name", ["worker_base", "developer"])
async def test_rendered_reference_snapshot_validates_and_preserves_effective_settings(
    expert_config_name,
):
    db = SimpleNamespace(
        get_user_settings=AsyncMock(return_value={"default_model": "gpt-4o"}),
        resolve_default_for_capability=AsyncMock(return_value=None),
        get_system_setting=AsyncMock(return_value={"value": {"enabled": True}}),
        get_user=AsyncMock(return_value={"id": USER, "is_admin": True}),
    )
    result = await snapshots.prepare_srw_snapshot(
        db,
        work_kind="Job",
        work_id=WORK,
        owner_id=USER,
        project_ids=[],
        config_name="worker_base",
        expert_id=None,
        description="Run a check",
        config_override={"workspace": {"backend": "virtual"}},
        datasource_ids=[],
        policy_revisions={},
        expert_row={
            "name": "native-inline",
            "harness_config_name": expert_config_name,
            "expert_type": "worker",
            "config": {},
            "prompts": {"persona": "exact native persona"},
        },
    )
    validate_documents([result["document"]])
    blob, policy = snapshots.srw_snapshot_config(result)
    assert (
        result["resolved"]["spec"]["execution"]["expert"]["inline"]["runtime"][
            "config"
        ]["config_name"]
        == expert_config_name
    )
    assert blob["agent"]["llm"]["model"] == "gpt-4o"
    assert policy["workspace"]["backend"] == "virtual"
    assert "remote" not in blob["agent"]["workspace"]
    assert blob["prompts"]["persona"] == "exact native persona"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("kind", "account", "system", "expert_config", "override", "model", "source"),
    [
        pytest.param(
            "Job",
            "mine",
            "theirs",
            {},
            {},
            "mine",
            "account_default",
            id="the owner's default model",
        ),
        pytest.param(
            "Job",
            None,
            "theirs",
            {},
            {},
            "theirs",
            "system_default",
            id="the installation's default model",
        ),
        pytest.param(
            "Job",
            "mine",
            "theirs",
            {"llm": {"model": "experts"}},
            {},
            "experts",
            "expert",
            id="the Expert's model",
        ),
        pytest.param(
            "Job",
            "mine",
            "theirs",
            {"llm": {"model": "experts"}},
            {"llm": {"model": "asked-for"}},
            "asked-for",
            "job",
            id="set on the job",
        ),
        pytest.param(
            "Job",
            "mine",
            "theirs",
            {},
            {"llm": {"model": "mine"}},
            "mine",
            "job",
            id="set on the job to the model the default also names",
        ),
        pytest.param(
            "Session",
            "mine",
            "theirs",
            {},
            {},
            "mine",
            None,
            id="a session's model can change, so it gets no record",
        ),
    ],
)
async def test_a_job_snapshot_records_where_its_model_came_from(
    monkeypatch, kind, account, system, expert_config, override, model, source
):
    """The record is the answer to "why this model" for the job's readers:
    written once at admission, in the frozen ``agent`` block."""
    from orchestrator.services import session_config_resolution

    async def can_run(*_args, **_kwargs):
        return None

    monkeypatch.setattr(
        session_config_resolution, "stale_account_model_reason", can_run
    )
    db = SimpleNamespace(
        get_user_settings=AsyncMock(
            return_value={"default_model": account} if account else {}
        ),
        resolve_default_for_capability=AsyncMock(return_value=system),
        get_system_setting=AsyncMock(return_value={"value": {"enabled": True}}),
        get_user=AsyncMock(return_value={"id": USER, "is_admin": True}),
    )
    result = await snapshots.prepare_srw_snapshot(
        db,
        work_kind=kind,
        work_id=WORK,
        owner_id=USER,
        project_ids=[],
        config_name="worker_base" if kind == "Job" else "session_base",
        expert_id=None,
        description="Run a check",
        config_override={"workspace": {"backend": "virtual"}, **override},
        datasource_ids=[],
        policy_revisions={},
        expert_row={
            "name": "native-inline",
            "expert_type": "worker" if kind == "Job" else "session",
            "config": expert_config,
            "prompts": {},
        },
    )
    blob, policy = snapshots.srw_snapshot_config(result)
    assert blob["agent"]["llm"]["model"] == model
    assert blob["agent"].get(snapshots.MODEL_SOURCE_KEY) == source
    # For readers only: the policy the dispatch check evaluates is untouched.
    assert snapshots.MODEL_SOURCE_KEY not in policy


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "kind, expert, layers, override, source",
    [
        ("Session", {}, [], {}, "default"),
        ("Session", {"auxiliary": {"temperature": 0.1}}, [], {}, "default"),
        ("Session", {"auxiliary": {"model": "aux"}}, [], {}, "chosen"),
        ("Session", {}, [{"auxiliary": {"model": "aux"}}], {}, "chosen"),
        ("Session", {}, [], {"auxiliary": {"model": "aux"}}, "chosen"),
        ("Job", {"auxiliary": {"model": "aux"}}, [], {}, None),
    ],
)
async def test_a_session_snapshot_records_whether_its_auxiliary_model_was_chosen(
    monkeypatch, kind, expert, layers, override, source
):
    """The merged value alone cannot say it, and an inline Expert leaves
    nothing else to look it up in."""
    from orchestrator.services import session_config_resolution

    async def can_run(*_args, **_kwargs):
        return None

    monkeypatch.setattr(
        session_config_resolution, "stale_account_model_reason", can_run
    )
    db = SimpleNamespace(
        get_user_settings=AsyncMock(return_value={}),
        resolve_default_for_capability=AsyncMock(return_value="aux"),
        get_system_setting=AsyncMock(return_value={"value": {"enabled": True}}),
        get_user=AsyncMock(return_value={"id": USER, "is_admin": True}),
    )
    result = await snapshots.prepare_srw_snapshot(
        db,
        work_kind=kind,
        work_id=WORK,
        owner_id=USER,
        project_ids=[],
        config_name="worker_base" if kind == "Job" else "session_base",
        expert_id=None,
        description="Run a check",
        config_override={"workspace": {"backend": "virtual"}, **override},
        datasource_ids=[],
        policy_revisions={},
        expert_row={
            "name": "native-inline",
            "expert_type": "worker" if kind == "Job" else "session",
            "config": expert,
            "harness_config_layers": layers,
            "prompts": {},
        },
    )
    blob, policy = snapshots.srw_snapshot_config(result)
    assert blob["agent"]["auxiliary"]["model"] == "aux"
    assert blob["agent"].get(snapshots.AUXILIARY_SOURCE_KEY) == source
    assert snapshots.AUXILIARY_SOURCE_KEY not in policy
    if kind == "Session":
        # A later settings change keeps the record.
        from shared.runtime.core.session_config_patch import patch_frozen_session

        patched, _policy, _delta = patch_frozen_session(
            blob, policy, {"llm": {"temperature": 0.3}}
        )
        assert patched["agent"][snapshots.AUXILIARY_SOURCE_KEY] == source


@pytest.mark.asyncio
async def test_generic_expert_cannot_fall_through_empty_compatibility_config():
    db = SimpleNamespace(
        get_expert_by_id=AsyncMock(return_value={"harness_adapter": None, "config": {}})
    )
    with pytest.raises(HTTPException, match="native manifest Job admission"):
        await snapshots.prepare_srw_snapshot(
            db,
            work_kind="Job",
            work_id=WORK,
            owner_id=USER,
            project_ids=[],
            config_name="worker_base",
            expert_id=WORK,
            description="Task",
            config_override=None,
            datasource_ids=[],
            policy_revisions={},
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("private_field", ["config", "harness_config_layers"])
async def test_native_private_roster_references_use_runner_visibility(private_field):
    db = SimpleNamespace(
        get_user_settings=AsyncMock(return_value={"default_model": "gpt-4o"}),
        resolve_default_for_capability=AsyncMock(return_value=None),
        get_system_setting=AsyncMock(return_value={"value": {"enabled": False}}),
        get_user=AsyncMock(return_value={"id": USER, "is_admin": False}),
        get_expert_visible_by_id=AsyncMock(return_value=None),
        get_expert_by_id=AsyncMock(
            side_effect=AssertionError("native reference bypassed runner visibility")
        ),
    )
    private = {"subagents": {"roster": {"hidden": {"$ref": WORK}}}}
    expert = {"expert_type": "worker", "config": {}, "prompts": {}}
    expert[private_field] = (
        [private] if private_field == "harness_config_layers" else private
    )
    result = await snapshots.prepare_srw_snapshot(
        db,
        work_kind="Job",
        work_id=WORK,
        owner_id=USER,
        project_ids=[],
        config_name="worker_base",
        expert_id=None,
        expert_row=expert,
        description="Task",
        config_override={"workspace": {"backend": "none"}},
        datasource_ids=[],
        policy_revisions={},
    )
    blob, _ = snapshots.srw_snapshot_config(result)
    db.get_expert_visible_by_id.assert_awaited_once_with(
        WORK, user_id=USER, project_ids=[], is_admin=False
    )
    db.get_expert_by_id.assert_not_awaited()
    assert "hidden" not in blob["agent"]["subagents"]["roster"]


@pytest.mark.asyncio
@pytest.mark.parametrize("private_field", ["config", "harness_config_layers"])
async def test_native_child_private_transport_is_rejected_before_resolution(
    monkeypatch,
    private_field,
):
    from orchestrator.services import config_resolver, session_config_resolution

    child = {"harness_adapter": "srw/v1", "config": {}, "prompts": {}}
    authority = {"workspace": {"remote": {"host": "unauthorized"}}}
    child[private_field] = (
        [authority] if private_field == "harness_config_layers" else authority
    )
    monkeypatch.setattr(
        session_config_resolution,
        "prefetch_roster_refs",
        AsyncMock(return_value={WORK: child}),
    )
    monkeypatch.setattr(
        config_resolver,
        "resolve_config",
        lambda **_: pytest.fail("Unvalidated child reached the resolver"),
    )
    db = SimpleNamespace(
        get_user_settings=AsyncMock(return_value={}),
        resolve_default_for_capability=AsyncMock(return_value=None),
    )
    with pytest.raises(HTTPException, match="runtime authority"):
        await snapshots.prepare_srw_snapshot(
            db,
            work_kind="Job",
            work_id=WORK,
            owner_id=USER,
            project_ids=[],
            config_name="worker_base",
            expert_id=None,
            expert_row={"config": {}, "prompts": {}, "expert_type": "worker"},
            description="Task",
            config_override=None,
            datasource_ids=[],
            policy_revisions={},
        )


@pytest.mark.parametrize(
    "fragment",
    [
        {"workspace": {"remote": {"host": "caller-supplied"}}},
        {"workspace": {"mounts": [{"source": "caller-supplied"}]}},
        {"connections": {"postgres": {"host": "caller-supplied"}}},
        {"env_keys": {"INTERNAL_KEY": "caller-supplied"}},
        {"runtime_actor": {"user_id": USER}},
        {"tools": {"canvas": ["run_command"]}},
        {"subagents": {"roster": {"child": {"tools": {"canvas": ["run_command"]}}}}},
    ],
)
def test_srw_private_authority_and_tool_smuggling_are_rejected(fragment):
    before = deepcopy(fragment)
    with pytest.raises(HTTPException):
        snapshots.validate_srw_authored_fragment(fragment)
    assert fragment == before


_DESK_GREETING = "Hello, this is the Example desk's AI assistant."
_DESK_FACTS = "The Example desk is open Monday to Friday."


async def _admit_expert(config, *, base="worker_base"):
    """Admit a Job for a DB expert whose fragment is ``config`` on ``base``."""
    db = SimpleNamespace(
        get_user_settings=AsyncMock(return_value={"default_model": "gpt-4o"}),
        resolve_default_for_capability=AsyncMock(return_value=None),
        get_system_setting=AsyncMock(return_value={"value": {"enabled": False}}),
        get_user=AsyncMock(return_value={"id": USER, "is_admin": False}),
    )
    return await snapshots.prepare_srw_snapshot(
        db,
        work_kind="Job",
        work_id=WORK,
        owner_id=USER,
        project_ids=[],
        config_name="worker_base",
        expert_id=None,
        expert_row={
            "name": "example-desk",
            "expert_type": "worker",
            "harness_config_name": base,
            "harness_asset_name": base if base != "worker_base" else None,
            "config": config,
            "prompts": {},
        },
        description="Answer the call",
        config_override={"workspace": {"backend": "none"}},
        datasource_ids=[],
        policy_revisions={},
    )


@pytest.mark.asyncio
async def test_a_partial_override_of_an_inherited_live_entry_is_admitted():
    """A DB expert on the receptionist overrides only the voice's greeting
    and facts; it inherits `driver: live` (it was refused with 422
    `subagents.roster.voice.live: requires driver: live`)."""
    result = await _admit_expert(
        {
            "subagents": {
                "roster": {
                    "voice": {
                        "live": {"greeting": _DESK_GREETING, "facts": _DESK_FACTS}
                    }
                }
            }
        },
        base="receptionist",
    )
    blob, policy = snapshots.srw_snapshot_config(result)
    voice = blob["agent"]["subagents"]["roster"]["voice"]
    assert voice["driver"] == "live"
    assert voice["live"]["greeting"] == _DESK_GREETING
    assert voice["live"]["facts"] == _DESK_FACTS
    assert voice["live"]["persona"].startswith("You are the receptionist")
    assert policy["subagents"]["roster"]["voice"]["driver"] == "live"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("config", "base", "message"),
    [
        # A live block on an entry that is not a live voice entry: each layer
        # is well formed, the merged entry is not.
        (
            {
                "subagents": {
                    "roster": {
                        "helper": {
                            "description": "An LLM helper.",
                            "live": {"greeting": _DESK_GREETING},
                        }
                    }
                }
            },
            "worker_base",
            "subagents.roster.helper.live: requires driver: live",
        ),
        (
            {"subagents": {"roster": {"voice": {"driver": None}}}},
            "receptionist",
            "subagents.roster.voice.live: requires driver: live",
        ),
        # Refused by the authored-fragment gate already.
        (
            {"subagents": {"roster": {"voice": {"driver": "phone"}}}},
            "receptionist",
            "'phone' is not a driver",
        ),
    ],
)
async def test_a_roster_that_breaks_the_live_contract_is_refused_at_admission(
    config, base, message
):
    with pytest.raises(HTTPException) as refused:
        await _admit_expert(config, base=base)
    assert refused.value.status_code == 422
    assert message in str(refused.value.detail)


@pytest.mark.asyncio
async def test_saved_native_expert_uses_runner_visibility_too():
    db = SimpleNamespace(
        get_user_settings=AsyncMock(return_value={"default_model": "gpt-4o"}),
        resolve_default_for_capability=AsyncMock(return_value=None),
        get_system_setting=AsyncMock(return_value={"value": {"enabled": False}}),
        get_user=AsyncMock(return_value={"id": USER, "is_admin": False}),
        get_expert_visible_by_id=AsyncMock(return_value=None),
        get_expert_by_id=AsyncMock(
            return_value={
                "harness_adapter": "srw/v1",
                "config": {"subagents": {"roster": {"hidden": {"$ref": USER}}}},
                "prompts": {},
                "expert_type": "worker",
            }
        ),
    )
    await snapshots.prepare_srw_snapshot(
        db,
        work_kind="Job",
        work_id=WORK,
        owner_id=USER,
        project_ids=[],
        config_name="worker_base",
        expert_id=WORK,
        description="Task",
        config_override={"workspace": {"backend": "none"}},
        datasource_ids=[],
        policy_revisions={},
    )
    db.get_expert_by_id.assert_awaited_once_with(WORK)
    db.get_expert_visible_by_id.assert_awaited_once_with(
        USER, user_id=USER, project_ids=[], is_admin=False
    )


@pytest.mark.asyncio
async def test_project_snapshot_uses_active_composition_without_live_expert_or_link(
    monkeypatch,
):
    from orchestrator.services import manifest_projects

    dependency = {
        "uid": USER,
        "revision": "active-project-revision",
        "resourceVersion": 3,
    }
    lookup = AsyncMock(
        return_value={
            "project_composed": True,
            "project_dependency": dependency,
            "harness_adapter": "srw/v1",
            "expert_type": "session",
            "config": {"llm": {"model": "gpt-4o"}},
            "harness_config_layers": [{"llm": {"temperature": 0.23}}],
            "prompts": {"persona": "active generation persona"},
            "manifest_uid": WORK,
            "manifest_revision": "frozen-source-revision",
        }
    )
    monkeypatch.setattr(manifest_projects, "project_expert_for_execution", lookup)
    db = SimpleNamespace(
        get_user_settings=AsyncMock(return_value={"default_model": "gpt-4o"}),
        resolve_default_for_capability=AsyncMock(return_value=None),
        get_system_setting=AsyncMock(return_value={"value": {"enabled": True}}),
        get_user=AsyncMock(return_value={"id": USER, "is_admin": True}),
        get_expert_by_id=AsyncMock(
            side_effect=AssertionError("live Expert used instead of composition")
        ),
        get_project_expert_link=AsyncMock(
            side_effect=AssertionError("live Project link mixed with composition")
        ),
    )
    result = await snapshots.prepare_srw_snapshot(
        db,
        work_kind="Session",
        work_id=WORK,
        owner_id=USER,
        project_ids=[USER],
        config_name="session_base",
        expert_id=WORK,
        description="Session",
        config_override={"workspace": {"backend": "none"}},
        datasource_ids=[],
        policy_revisions={},
    )
    lookup.assert_awaited_once_with(
        db, USER, expert_id=WORK, role="session", config_name="session_base"
    )
    blob, _ = snapshots.srw_snapshot_config(result)
    assert blob["prompts"]["persona"] == "active generation persona"
    assert blob["agent"]["llm"]["temperature"] == 0.23
    assert dependency in result["dependencies"]
    assert {"uid": WORK, "revision": "frozen-source-revision"} in result["dependencies"]


def test_runtime_bindings_do_not_replace_frozen_model_or_mutate_snapshot():
    blob = {
        "agent": {
            "llm": {"model": "admitted"},
            "workspace": {"backend": "sandbox"},
            "tools": {"workspace": ["read_file"]},
        },
        "prompts": {"persona": "admitted prompt"},
    }
    policy = deepcopy(blob["agent"])
    original = deepcopy(blob)
    delivered, checked = snapshots.apply_srw_delivery_bindings(
        blob,
        policy,
        {
            "llm": {"model": "changed-after-admission"},
            "workspace": {"remote": {"host": "authorized-workspace"}},
        },
    )
    assert delivered["agent"]["llm"]["model"] == "admitted"
    assert checked["workspace"]["remote"]["host"] == "authorized-workspace"
    assert blob == original


@pytest.mark.parametrize("workspace", ["vm", "denied-sandbox"])
def test_workspace_sudo_policy_survives_frozen_srw_delivery(workspace):
    from orchestrator.services.job_workspace_runtime import (
        apply_sticky_sudo_denial,
        inject_vm_workspace_config,
    )

    blob = {
        "agent": {
            "llm": {"model": "admitted"},
            "workspace": {"backend": "sandbox"},
            "shell": {"sudo_action": "freeze", "max_tabs": 4},
        }
    }
    policy = deepcopy(blob["agent"])
    original = deepcopy((blob, policy))
    override = {
        "llm": {"model": "changed-after-admission"},
        "shell": {"max_tabs": 99},
    }
    if workspace == "vm":
        override = inject_vm_workspace_config(
            override, {"status": "ready", "ssh_host": "authorized-vm"}
        )
        expected_action = "allow"
    else:
        override["workspace"] = {"backend": "sandbox"}
        override = apply_sticky_sudo_denial(
            {
                "context": {
                    "sudo_denial": {
                        "denied": True,
                        "decided_by": "operator",
                        "reason": "Use a local virtual environment",
                    }
                }
            },
            override,
        )
        expected_action = "block"

    delivered, checked = snapshots.apply_srw_delivery_bindings(blob, policy, override)
    for settings in (delivered["agent"], checked):
        assert settings["shell"]["sudo_action"] == expected_action
        assert settings["shell"]["max_tabs"] == 4
        assert settings["llm"]["model"] == "admitted"
        if workspace == "denied-sandbox":
            assert (
                settings["shell"]["sudo_block_message"]
                == override["shell"]["sudo_block_message"]
            )
    assert (blob, policy) == original


@pytest.mark.asyncio
async def test_connection_binding_is_task_local():
    outer, other = Connection(), Connection()
    db = database(other)
    async with db.using_connection(outer):
        async with db.acquire() as current:
            assert current is outer

        async def child():
            async with db.acquire() as current:
                assert current is other

        await asyncio.create_task(child())
    async with db.acquire() as current:
        assert current is other


@pytest.mark.asyncio
async def test_datasource_lock_reentry_is_limited_to_owning_task():
    db = database(Connection())
    acquisitions = []

    @asynccontextmanager
    async def acquire_lock(key, **kwargs):
        acquisitions.append((key, asyncio.current_task()))
        yield True

    db._dedicated_session_advisory_lock = acquire_lock
    async with db.thread_datasource_lock(WORK):
        async with db.thread_datasource_lock(WORK):
            assert len(acquisitions) == 1

        async def child():
            async with db.thread_datasource_lock(WORK):
                assert len(acquisitions) == 2

        await asyncio.create_task(child())
    assert acquisitions[0][1] is not acquisitions[1][1]


@pytest.mark.asyncio
async def test_configuration_transaction_locks_delivery_before_connection_and_row():
    connection = Connection()
    db = database(connection)
    events = []

    @asynccontextmanager
    async def delivery_lock(_thread_id):
        assert not connection.in_transaction
        events.append("delivery")
        yield

    async def execute(query, *args):
        assert connection.in_transaction
        assert "pg_advisory_xact_lock" in query
        # The catalog lock before the caller locks the thread row: the
        # connector write-through takes it before the datasource rows.
        events.append("catalog" if "srw-resource-catalog" in query else "config")

    db.thread_datasource_lock = delivery_lock
    connection.execute = execute
    async with db.thread_configuration_transaction(WORK) as current:
        assert current is connection
        events.append("row")
    assert events == ["delivery", "config", "catalog", "row"]


@pytest.mark.asyncio
async def test_session_update_rolls_back_settings_when_revision_capture_fails(
    monkeypatch,
):
    import orchestrator.main as main
    from orchestrator.services import thread_config_update

    thread = {"id": WORK, "metadata": {}}

    class SessionConnection(Connection):
        async def fetchrow(self, query, *args):
            if "SELECT * FROM threads" in query:
                return thread
            return await super().fetchrow(query, *args)

        async def execute(self, query, *args):
            if "pg_advisory_xact_lock" in query:
                return "SELECT 1"
            return await super().execute(query, *args)

    connection = SessionConnection()
    db = database(connection)

    @asynccontextmanager
    async def delivery_lock(_thread_id):
        yield

    async def change_settings(*_args, **_kwargs):
        assert connection.in_transaction
        connection.jobs.append({"settings": "accepted", "datasources": [WORK]})
        return {}, [WORK]

    db.thread_datasource_lock = delivery_lock
    db.refresh_session_execution = AsyncMock(
        side_effect=HTTPException(409, "capture failed")
    )
    monkeypatch.setattr(main.app.state.resources, "postgres_db", db)
    monkeypatch.setattr(
        thread_config_update, "apply_thread_config_update_locked", change_settings
    )
    with pytest.raises(HTTPException, match="capture failed"):
        await control_seams.apply_thread_config_update(
            WORK, thread, {}, [WORK], request=None, actor=None
        )
    assert connection.jobs == []
    db.refresh_session_execution.assert_awaited_once_with(
        WORK, conn=connection, config_override={}
    )


def test_historical_import_uses_paused_blob_without_current_expert_resolution(
    monkeypatch,
):
    from orchestrator.operator_cli.manifest_execution_migration import (
        historical_snapshot,
    )
    from orchestrator.services import config_resolver

    monkeypatch.setattr(
        config_resolver,
        "resolve_config",
        lambda **_: pytest.fail("historical import re-resolved current files"),
    )
    blob = {
        "agent": {
            "llm": {"model": "historical-model", "temperature": 0.17},
            "workspace": {"backend": "sandbox", "remote": {"host": "retired-host"}},
        },
        "prompts": {"persona": "historical prompt"},
        "instructions": "historical instructions",
    }
    row = {
        "id": WORK,
        "user_id": USER,
        "status": "paused",
        "resolved_config": blob,
        "config_name": "removed-profile",
        "context": {},
    }
    result = historical_snapshot(
        row, work_kind="Job", image="installed-reference-image"
    )
    resumed, _ = snapshots.srw_snapshot_config(result)
    assert resumed["agent"]["llm"] == blob["agent"]["llm"]
    assert resumed["prompts"] == blob["prompts"]
    assert resumed["instructions"] == "historical instructions"
    assert "remote" not in resumed["agent"]["workspace"]
    assert row["status"] == "paused"
    assert row["resolved_config"] is blob


@pytest.mark.parametrize("kind", ["Job", "Session"])
def test_unfrozen_history_is_reported_without_fabricating_parity(kind):
    from orchestrator.operator_cli.manifest_execution_migration import (
        historical_snapshot,
    )

    row = {"id": WORK, "user_id": USER, "metadata": {}, "context": {}}
    assert historical_snapshot(row, work_kind=kind, image="installed") is None


@pytest.mark.asyncio
async def test_session_delivery_reads_snapshot_without_live_config_lookup(monkeypatch):
    from orchestrator.services import session_config_resolution as sessions

    frozen = snapshots.rendered_srw_snapshot(
        {
            "agent": {"llm": {"model": "frozen"}, "workspace": {"backend": "virtual"}},
            "prompts": {"persona": "frozen prompt"},
        },
        {"llm": {"model": "frozen"}, "workspace": {"backend": "virtual"}},
        work_kind="Session",
        work_id=WORK,
        owner_id=USER,
        project_ids=[],
        config_name="removed-config",
        description="Session",
        datasource_ids=[],
        policy_revisions={},
        image="installed",
        dependencies=[],
    )
    frozen.update(id=uuid4(), generation=2)
    db = SimpleNamespace(fetchrow=AsyncMock(return_value=frozen))
    check = AsyncMock()
    deps = SimpleNamespace(
        store=db,
        enforce_dispatch_grants=check,
        thread_project_ids=AsyncMock(return_value=[]),
        thread_has_knowledge_scope=AsyncMock(return_value=False),
        inject_thread_dispatch_credentials=AsyncMock(side_effect=lambda co, **_: co),
    )
    monkeypatch.setattr(
        sessions, "acknowledged_grant_strip", AsyncMock(return_value=None)
    )
    monkeypatch.setattr(
        sessions, "resolve_config", lambda **_: pytest.fail("live resolver used")
    )
    delivered = await sessions.resolve_session_config(
        {"id": WORK, "user_id": USER, "permission_mode": "autonomous"},
        {},
        dependencies=deps,
    )
    assert delivered["agent"]["llm"]["model"] == "frozen"
    assert delivered["execution_snapshot"]["generation"] == 2
    assert delivered["agent"]["interactive"]["permission_mode"] == "autonomous"
    check.assert_awaited_once()
    assert check.await_args.args[0]["interactive"]["permission_mode"] == "autonomous"


@pytest.mark.asyncio
@pytest.mark.parametrize("recipient_supports_snapshot", [True, False])
async def test_job_resume_uses_frozen_config_and_requires_capable_recipient(
    monkeypatch, recipient_supports_snapshot
):
    import orchestrator.main as main

    frozen = snapshots.rendered_srw_snapshot(
        {
            "agent": {
                "llm": {"model": "admitted-model"},
                "workspace": {"backend": "none"},
            },
            "prompts": {"persona": "admitted prompt"},
        },
        {"llm": {"model": "admitted-model"}, "workspace": {"backend": "none"}},
        work_kind="Job",
        work_id=WORK,
        owner_id=USER,
        project_ids=[],
        config_name="removed-expert-profile",
        description="Task",
        datasource_ids=[],
        policy_revisions={},
        image="installed",
        dependencies=[],
    )
    frozen.update(id=uuid4(), generation=1)
    job = {
        "id": WORK,
        "user_id": USER,
        "status": "paused",
        "config_name": "changed-profile",
        "config_override": {
            "llm": {"model": "changed-model"},
            "workspace": {"backend": "none"},
        },
        "context": {},
    }
    agent = {"id": USER, "pod_ip": "127.0.0.1", "pod_port": 8001}
    db = SimpleNamespace(
        fetchrow=AsyncMock(return_value=frozen),
        managed_repository_authorities_are_current=AsyncMock(return_value=True),
        update_job_status=AsyncMock(),
        heartbeat=AsyncMock(),
        get_expert_by_id=AsyncMock(side_effect=AssertionError("live Expert read")),
        get_workspace_network_tier=AsyncMock(return_value="internet-only"),
    )
    sent = []

    class Client:
        def __init__(self, **kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

        async def get(self, url):
            return SimpleNamespace(
                status_code=200,
                json=lambda: {
                    "capabilities": {
                        "resolved_config_resume": recipient_supports_snapshot
                    }
                },
            )

        async def post(self, url, *, json):
            sent.append(deepcopy(json))
            return SimpleNamespace(status_code=200)

    decision = SimpleNamespace(
        ready=True,
        effective_backend="none",
        safe_projection=lambda: {"effective_backend": "none"},
    )
    check = AsyncMock()
    monkeypatch.setattr(main.app.state.resources, "postgres_db", db)
    monkeypatch.setattr(
        main.app.state.resources.settings, "completion_commands_enabled", False
    )
    monkeypatch.setattr(
        job_workspace_authority_module,
        "prepare_job_workspace_runtime",
        AsyncMock(return_value=("proceed", job, None)),
    )
    monkeypatch.setattr(
        job_workspace_authority_module,
        "attest_pinned_k8s_job_workspace",
        AsyncMock(return_value=(job, None)),
    )
    monkeypatch.setattr(
        job_datasource_selection_module,
        "resolve_authorized_job_datasources",
        AsyncMock(return_value=[]),
    )
    monkeypatch.setattr(
        job_start_bundle_module, "job_project_repositories", AsyncMock(return_value=[])
    )
    monkeypatch.setattr(
        managed_repository_authority_module,
        "authorize_job_repository_transport",
        AsyncMock(return_value=(None, [], [])),
    )
    monkeypatch.setattr(
        job_workspace_runtime_module,
        "inject_matching_workspace_config",
        lambda _job, co, **_: (co, decision),
    )
    monkeypatch.setattr(
        workspace_tier_policy_module, "inject_lite_workspace_config", lambda co, **_: co
    )
    monkeypatch.setattr(deployment_gates_module, "is_experts_db_enabled", lambda: False)
    monkeypatch.setattr(
        grant_enforcement_module, "user_experts_enabled", AsyncMock(return_value=True)
    )
    monkeypatch.setattr(grant_enforcement_module, "enforce_dispatch_grants", check)
    monkeypatch.setattr(
        job_dispatch_credentials_module,
        "inject_dispatch_credentials",
        AsyncMock(side_effect=lambda _job, co, **_: co),
    )
    monkeypatch.setattr(
        config_resolver_module,
        "resolve_config",
        lambda **_: pytest.fail("resume used live SRW resolver"),
    )
    monkeypatch.setattr(
        runtime_actor_module,
        "mint_worker_runtime_actor",
        AsyncMock(return_value=SimpleNamespace(to_payload=lambda: {})),
    )
    monkeypatch.setattr(
        job_workspace_authority_module,
        "pinned_k8s_job_workspace_authority_is_current",
        AsyncMock(return_value=True),
    )
    monkeypatch.setattr(
        controls_composition,
        "prepare_pinned_job_mutation_target",
        AsyncMock(
            return_value=SimpleNamespace(
                agent=agent, recipient=SimpleNamespace(model_dump=lambda **_: {})
            )
        ),
    )
    monkeypatch.setattr(httpx, "AsyncClient", Client)

    assert (
        await control_seams.resume_job_on_agent(job, agent)
        is recipient_supports_snapshot
    )
    if recipient_supports_snapshot:
        assert sent[0]["resolved_config"]["agent"]["llm"]["model"] == "admitted-model"
        assert sent[0]["resolved_config"]["prompts"]["persona"] == "admitted prompt"
        assert "config_override" not in sent[0]
        check.assert_awaited_once()
    else:
        assert sent == []
        db.update_job_status.assert_not_awaited()
    db.get_expert_by_id.assert_not_awaited()


@pytest.mark.asyncio
async def test_resume_preflight_checks_frozen_policy_without_live_expert(monkeypatch):
    monkeypatch.setattr(
        "orchestrator.services.vm_workspace_recovery_store.VMWorkspaceRecoveryStore.unresolved_participation",
        AsyncMock(return_value=None),
    )
    import orchestrator.main as main

    frozen = snapshots.rendered_srw_snapshot(
        {
            "agent": {
                "llm": {"model": "admitted-model"},
                "workspace": {"backend": "none"},
            },
            "prompts": {},
        },
        {"llm": {"model": "admitted-model"}, "workspace": {"backend": "none"}},
        work_kind="Job",
        work_id=WORK,
        owner_id=USER,
        project_ids=[],
        config_name="removed-expert-profile",
        description="Task",
        datasource_ids=[],
        policy_revisions={},
        image="installed",
        dependencies=[],
    )
    job = {
        "id": WORK,
        "user_id": USER,
        "status": "paused",
        "execution_harness_adapter": "srw/v1",
        "config_name": "removed-profile",
        "context": {},
    }
    db = SimpleNamespace(fetchrow=AsyncMock(return_value=frozen))
    check = AsyncMock(
        side_effect=grant_enforcement_module.GrantDenied(["revoked model grant"])
    )
    monkeypatch.setattr(main.app.state.resources, "postgres_db", db)
    monkeypatch.setattr(
        main.app.state.resources.completion_control_boundary, "guard", AsyncMock()
    )
    monkeypatch.setattr(
        grant_enforcement_module, "user_experts_enabled", AsyncMock(return_value=True)
    )
    monkeypatch.setattr(grant_enforcement_module, "enforce_dispatch_grants", check)
    monkeypatch.setattr(
        config_resolver_module,
        "resolve_config",
        lambda **_: pytest.fail("resume preflight read live config"),
    )
    with pytest.raises(HTTPException) as denied:
        await control_seams.resume_job_internal(WORK, user={"id": USER}, job=job)
    assert denied.value.status_code == 403
    assert check.await_args.args[0]["llm"]["model"] == "admitted-model"


@pytest.mark.asyncio
async def test_migration_preview_is_read_only_and_apply_preserves_lifecycle():
    from orchestrator.operator_cli.manifest_execution_migration import migrate_batch

    row = {
        "id": WORK,
        "user_id": USER,
        "project_id": None,
        "status": "paused",
        "context": {},
        "resolved_config": {
            "agent": {
                "llm": {"model": "private-model"},
                "workspace": {"backend": "none"},
            },
            "prompts": {"persona": "private-prompt"},
        },
    }

    class ImportConnection(Connection):
        async def fetchrow(self, query, *args):
            if "SELECT * FROM jobs" in query:
                return deepcopy(row)
            return await super().fetchrow(query, *args)

        async def fetchval(self, query, *args):
            assert "FROM srw_execution_specs" in query
            return self.execution is not None

    connection = ImportConnection()
    db = database(connection)
    db.fetch = AsyncMock(return_value=[{"id": WORK}])
    preview = await migrate_batch(db, apply=False, kind="Job", limit=1)
    assert preview["counts"] == {"ready": 1}
    assert preview["nextCursor"] == f"Job:{WORK}"
    assert connection.execution is None
    applied = await migrate_batch(db, apply=True, kind="Job", limit=1)
    assert applied["counts"] == {"imported": 1}
    assert row["status"] == "paused"
    assert len(connection.revisions) == 1
    encoded = json.dumps(applied)
    assert "private-model" not in encoded and "private-prompt" not in encoded
    await migrate_batch(db, apply=True, kind="Job", limit=1)
    assert len(connection.revisions) == 1


# --------------------------------------------------------------------------- #
# Inline Experts (creation UI slice S2). A creation request may carry the
# complete authored definition instead of a catalogue selector. Built from the
# selected Expert's authored fragment, it must freeze exactly what selecting
# that Expert freezes. The only legitimate difference is provenance: a selected
# Expert pins its own resource revision in ``dependencies``; an inline Expert
# is owned by its work and pins only what it references (its roster).
# --------------------------------------------------------------------------- #

INSTALLED_IMAGE = "installed:1"
DB_EXPERT = "44444444-4444-4444-8444-444444444444"
DB_EXPERT_RESOURCE = "55555555-5555-4555-8555-555555555555"
_SHIPPED_EXPERTS = sorted(
    name for name in shipped_catalog() if not name.startswith("subagent-")
)


@pytest.fixture
def frozen_render_time(monkeypatch):
    """Both renders carry the same ``resolved_at`` render timestamp.

    It is the one field that legitimately differs between two renders made a
    few milliseconds apart; fixing it lets the comparison include the task
    document and its content revision byte for byte.
    """
    render = config_resolver_module.serialize_resolved_config

    def fixed_time(*args, **kwargs):
        return {**render(*args, **kwargs), "resolved_at": "2026-10-06T12:00:00+00:00"}

    monkeypatch.setattr(config_resolver_module, "serialize_resolved_config", fixed_time)


def _parity_db(**extra):
    return SimpleNamespace(
        manifest_runtime_image=INSTALLED_IMAGE,
        get_user_settings=AsyncMock(return_value={"default_model": "gpt-4o"}),
        resolve_default_for_capability=AsyncMock(return_value=None),
        get_system_setting=AsyncMock(return_value={"value": {"enabled": True}}),
        get_user=AsyncMock(return_value={"id": USER, "is_admin": True}),
        **extra,
    )


def _inline_row(runtime_config, *, role):
    """The row admission builds from ``{"inline": {"runtime": ...}}``."""
    from orchestrator.schemas.inline_expert import InlineExpertSelection
    from orchestrator.services.inline_expert import admit_inline_expert

    selection = InlineExpertSelection.model_validate(
        {
            "inline": {
                "runtime": {"adapter": "srw/v1", "config": deepcopy(runtime_config)}
            }
        }
    )
    return admit_inline_expert(
        selection.inline, role=role, trusted_image=INSTALLED_IMAGE
    )


async def _freeze(db, kind, **selection):
    return await snapshots.prepare_srw_snapshot(
        db,
        work_kind=kind,
        work_id=WORK,
        owner_id=USER,
        project_ids=[],
        description="Parity check",
        config_override={"workspace": {"backend": "virtual"}},
        datasource_ids=[],
        policy_revisions={},
        **selection,
    )


def _assert_same_frozen_execution(selected, inline, *, expert_resource):
    """Everything delivered is identical; only the Expert's own pin differs.

    Compared: the rendered blob and the policy the PDP checks (inside
    ``document``/``resolved``), the config and asset names, the task document,
    its content ``revision`` and the adapter. Excluded: the selected Expert's
    own ``dependencies`` entry, which is catalogue provenance an inline copy
    by definition does not have. Roster references are pinned identically.
    """
    own = selected["dependencies"][0]
    assert own["uid"] == expert_resource["id"]
    assert own["revision"] == expert_resource["revision"]
    assert inline["dependencies"] == selected["dependencies"][1:]
    assert all(dep["uid"] != expert_resource["id"] for dep in inline["dependencies"])
    assert inline.keys() == selected.keys()
    for key in selected.keys() - {"dependencies"}:
        assert inline[key] == selected[key], key


def _role_base(kind):
    return "session_base" if kind == "Session" else "worker_base"


@pytest.mark.asyncio
@pytest.mark.parametrize("name", _SHIPPED_EXPERTS)
async def test_inline_copy_of_a_bundled_expert_freezes_what_its_selector_freezes(
    monkeypatch, frozen_render_time, name
):
    catalog = serve_shipped_catalog(monkeypatch)
    resource = catalog[name]
    annotations = resource["document"]["metadata"]["annotations"]
    kind = "Session" if annotations["srw.io/expert-type"] == "session" else "Job"
    db = _parity_db()

    # Selector: what job/session admission passes for expert="<name>".
    selected = await _freeze(db, kind, config_name=name, expert_id=None)
    # Inline: the authored resource's runtime config, verbatim, plus the role
    # base admission persists for an Expert without catalogue identity.
    inline = await _freeze(
        db,
        kind,
        config_name=_role_base(kind),
        expert_id=None,
        expert_row=_inline_row(
            authored_runtime_config(name),
            role="session" if kind == "Session" else "worker",
        ),
    )
    _assert_same_frozen_execution(selected, inline, expert_resource=resource)


@pytest.mark.asyncio
async def test_parity_covers_a_materialized_roster(monkeypatch, frozen_render_time):
    """The developer's roster is resolved from the Catalog in both forms."""
    catalog = serve_shipped_catalog(monkeypatch)
    db = _parity_db()
    inline = await _freeze(
        db,
        "Job",
        config_name="worker_base",
        expert_id=None,
        expert_row=_inline_row(authored_runtime_config("developer"), role="worker"),
    )
    blob, _ = snapshots.srw_snapshot_config(inline)
    assert set(blob["agent"]["subagents"]["roster"]) >= {"explorer", "implementer"}
    assert {
        "uid": catalog["subagent-explorer"]["id"],
        "revision": "sha256:" + "1" * 64,
    } in (inline["dependencies"])


@pytest.mark.asyncio
async def test_inline_copy_of_a_worker_expert_in_a_session_matches_its_selector(
    monkeypatch, frozen_render_time
):
    """A cross-role pick re-roots the same way whichever form it arrives in."""
    catalog = serve_shipped_catalog(monkeypatch)
    db = _parity_db()
    selected = await _freeze(db, "Session", config_name="developer", expert_id=None)
    inline = await _freeze(
        db,
        "Session",
        config_name="session_base",
        expert_id=None,
        expert_row=_inline_row(authored_runtime_config("developer"), role="session"),
    )
    _assert_same_frozen_execution(
        selected, inline, expert_resource=catalog["developer"]
    )


def _db_expert(role):
    from orchestrator.services.manifest_experts import (
        expert_manifest,
        project_expert_resource,
    )

    row = {
        "id": DB_EXPERT,
        "name": "careful-reviewer",
        "display_name": "Careful reviewer",
        "description": "Reviews twice.",
        "icon": "rate_review",
        "color": "#336699",
        "tags": ["review"],
        "expert_type": role,
        "owner_id": USER,
        "is_global": False,
        "config": {
            "llm": {"model": "gpt-4o", "temperature": 0.2},
            "tools": {"research": ["web_search"], "citation": []},
            "workspace": {"git_versioning": False},
            "subagents": {"roster": {"explorer": {"$ref": "subagents/explorer"}}},
        },
        "prompts": {
            "persona": "A careful, terse reviewer.",
            "instructions": "Check every claim twice.",
        },
    }
    document = expert_manifest(row)
    resource = {
        "id": DB_EXPERT_RESOURCE,
        "document": document,
        "revision": "sha256:" + "2" * 64,
        "resource_version": 3,
    }
    return project_expert_resource(row, resource), resource


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["Job", "Session"])
@pytest.mark.parametrize("source", ["export", "resource"])
async def test_inline_copy_of_a_db_expert_freezes_what_its_id_freezes(
    monkeypatch, frozen_render_time, kind, source
):
    from orchestrator.services.expert_catalog import db_expert_to_bundle_src
    from shared.runtime.core.expert_resolution import to_export_bundle

    serve_shipped_catalog(monkeypatch)
    role = "session" if kind == "Session" else "worker"
    projected, resource = _db_expert(role)
    db = _parity_db(get_expert_by_id=AsyncMock(return_value=deepcopy(projected)))
    selected = await _freeze(
        db, kind, config_name=_role_base(kind), expert_id=DB_EXPERT
    )

    if source == "export":
        # GET /api/experts/{id}/export -> {config, prompts, ...}: the cockpit
        # copies the two authored fields into runtime.config.
        bundle = to_export_bundle(db_expert_to_bundle_src(projected))
        runtime_config = {"config": bundle["config"], "prompts": bundle["prompts"]}
    else:
        # GET /api/resources/{manifest_uid} -> document.spec.runtime.config.
        runtime_config = resource["document"]["spec"]["runtime"]["config"]
    inline = await _freeze(
        db,
        kind,
        config_name=_role_base(kind),
        expert_id=None,
        expert_row=_inline_row(runtime_config, role=role),
    )
    _assert_same_frozen_execution(selected, inline, expert_resource=resource)


@pytest.mark.asyncio
async def test_a_changed_inline_expert_is_what_gets_frozen(monkeypatch):
    serve_shipped_catalog(monkeypatch)
    db = _parity_db()
    authored = authored_runtime_config("developer")
    changed = deepcopy(authored)
    changed["config"]["llm"] = {**changed["config"].get("llm", {}), "model": "o3"}
    changed["config"]["tools"]["research"] = []
    changed["prompts"] = {"instructions": "Edited in the creation form."}

    unchanged_blob, unchanged_policy = snapshots.srw_snapshot_config(
        await _freeze(
            db,
            "Job",
            config_name="worker_base",
            expert_id=None,
            expert_row=_inline_row(authored, role="worker"),
        )
    )
    blob, policy = snapshots.srw_snapshot_config(
        await _freeze(
            db,
            "Job",
            config_name="worker_base",
            expert_id=None,
            expert_row=_inline_row(changed, role="worker"),
        )
    )
    assert unchanged_blob["agent"]["llm"]["model"] == "gpt-4o"
    assert unchanged_policy["tools"]["research"]
    assert blob["agent"]["llm"]["model"] == "o3"
    assert policy["llm"]["model"] == "o3"
    assert policy["tools"]["research"] == []
    assert blob["prompts"]["instructions"] == "Edited in the creation form."
    # The authored reasoning level the form did not touch survives the copy.
    assert blob["agent"]["llm"]["reasoning_level"] == "high"


CUSTOM_HARNESS = "example.invalid/h@sha256:" + "b" * 64
APPROVED_HARNESSES = ({"name": "cc", "image": CUSTOM_HARNESS},)
SAVED_EXPERT = "77777777-7777-4777-8777-777777777777"


def _saved_expert_db(image=CUSTOM_HARNESS, *, approved=APPROVED_HARNESSES):
    """A saved SRW Expert naming ``image``, on an installation at installed:1."""
    runtime = {"adapter": "srw/v1"}
    if image is not None:
        runtime["image"] = image
    return SimpleNamespace(
        manifest_runtime_image="installed:1",
        manifest_approved_images=approved,
        get_expert_by_id=AsyncMock(
            return_value={
                "id": SAVED_EXPERT,
                "name": "custom-harness",
                "harness_adapter": "srw/v1",
                "expert_type": "worker",
                "config": {},
                "prompts": {},
                "harness_config_layers": [],
                "manifest": {"spec": {"runtime": runtime}},
            }
        ),
        get_user_settings=AsyncMock(return_value={"default_model": "gpt-4o"}),
        resolve_default_for_capability=AsyncMock(return_value=None),
        get_system_setting=AsyncMock(return_value={"value": {"enabled": True}}),
        get_user=AsyncMock(return_value={"id": USER, "is_admin": True}),
    )


async def _saved_expert_snapshot(db, kind="Job", **extra):
    return await snapshots.prepare_srw_snapshot(
        db,
        work_kind=kind,
        work_id=WORK,
        owner_id=USER,
        project_ids=[],
        config_name="worker_base" if kind == "Job" else "session_base",
        expert_id=SAVED_EXPERT,
        description="Run on the Expert's harness",
        config_override={},
        datasource_ids=[],
        policy_revisions={},
        **extra,
    )


@pytest.mark.asyncio
async def test_a_session_snapshot_refuses_an_approved_image_expert_as_jobs_only():
    with pytest.raises(HTTPException) as refused:
        await _saved_expert_snapshot(_saved_expert_db(), kind="Session")
    assert refused.value.status_code == 422
    assert "jobs only" in refused.value.detail


@pytest.mark.asyncio
async def test_a_job_snapshot_records_the_experts_approved_image():
    result = await _saved_expert_snapshot(
        _saved_expert_db(), harness_image=CUSTOM_HARNESS
    )
    validate_documents([result["document"]])
    for key in ("document", "resolved"):
        runtime = result[key]["spec"]["execution"]["expert"]["inline"]["runtime"]
        assert runtime["image"] == CUSTOM_HARNESS


@pytest.mark.asyncio
async def test_a_custom_image_expert_never_falls_back_to_the_installed_image():
    """Automations, loops, officer and verification paths create jobs without
    job admission; such a job must be refused, not run on the default image."""
    with pytest.raises(HTTPException) as refused:
        await _saved_expert_snapshot(_saved_expert_db())
    assert refused.value.status_code == 422
    assert refused.value.detail == (
        "This Expert's harness image runs only through job admission."
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("expert_image", [None, "installed:1"])
async def test_a_harness_image_the_expert_does_not_name_is_refused(expert_image):
    with pytest.raises(HTTPException) as refused:
        await _saved_expert_snapshot(
            _saved_expert_db(expert_image), harness_image=CUSTOM_HARNESS
        )
    assert refused.value.status_code == 422


@pytest.mark.asyncio
@pytest.mark.parametrize("expert_image", [None, "installed:1"])
async def test_an_installed_image_expert_records_the_installed_image(expert_image):
    result = await _saved_expert_snapshot(_saved_expert_db(expert_image))
    runtime = result["resolved"]["spec"]["execution"]["expert"]["inline"]["runtime"]
    assert runtime["image"] == "installed:1"


@pytest.mark.asyncio
async def test_an_image_off_the_approved_list_is_refused_at_the_snapshot():
    with pytest.raises(HTTPException) as refused:
        await _saved_expert_snapshot(
            _saved_expert_db(approved=()), harness_image=CUSTOM_HARNESS
        )
    assert refused.value.status_code == 422
    assert "approved list" in refused.value.detail


@pytest.mark.asyncio
@pytest.mark.parametrize("harness_image", [CUSTOM_HARNESS, None])
async def test_job_insert_forwards_its_harness_image_to_its_snapshot(
    monkeypatch, harness_image
):
    connection = Connection()
    db = database(connection)
    capture = AsyncMock(side_effect=HTTPException(409, "stop after capture"))
    monkeypatch.setattr(snapshots, "capture_execution", capture)
    with pytest.raises(HTTPException):
        await db.create_job(
            description="Task",
            job_id=WORK,
            expert_id=SAVED_EXPERT,
            harness_image=harness_image,
        )
    assert capture.await_args.kwargs["harness_image"] == harness_image
    assert connection.jobs == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("expert", "request_tools", "expected"),
    [
        ({}, {}, ["email_read", "email_draft"]),
        ({"email": []}, {}, []),
        ({}, {"email": []}, []),
        (
            {"email": ["email_read"]},
            {"email": ["email_read", "email_send"]},
            ["email_read"],
        ),
    ],
)
async def test_job_mail_delivery_distinguishes_disconnected_default_from_explicit_limit(
    expert, request_tools, expected
):
    from shared.datasource_policy import narrow_mail_tools

    db = SimpleNamespace(
        get_user_settings=AsyncMock(return_value={"default_model": "gpt-4o"}),
        resolve_default_for_capability=AsyncMock(return_value=None),
        get_system_setting=AsyncMock(return_value={"value": {"enabled": True}}),
        get_user=AsyncMock(return_value={"id": USER, "is_admin": True}),
    )
    result = await snapshots.prepare_srw_snapshot(
        db,
        work_kind="Job",
        work_id=WORK,
        owner_id=USER,
        project_ids=[],
        config_name="general-worker",
        expert_id=None,
        description="Prepare a draft",
        config_override={"tools": request_tools} if request_tools else None,
        datasource_ids=[],
        policy_revisions={},
        expert_row={
            "name": "mail-test",
            "harness_config_name": "worker_base",
            "expert_type": "worker",
            "config": {"tools": expert},
            "prompts": {},
        },
    )
    blob, policy = snapshots.srw_snapshot_config(result)
    before = deepcopy(policy)
    override = snapshots.job_delivery_override(blob, policy)
    tools = override.get("tools", {})
    tools = {
        **tools,
        **narrow_mail_tools({"email": ["email_read", "email_draft"]}, tools),
    }
    delivered, checked = snapshots.apply_srw_delivery_bindings(
        blob, policy, {"tools": tools}
    )
    assert delivered["agent"]["tools"]["email"] == checked["tools"]["email"] == expected
    assert policy == before
