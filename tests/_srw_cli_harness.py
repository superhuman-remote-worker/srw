"""Run the built ``srw`` binary against real routers on a loopback port.

No fixture in this suite serves the orchestrator over TCP, so this builds one
from parts that each have a precedent here: a ``PostgresContainer`` loaded
with ``schema_current.sql``, the real routers mounted with
``tests/_mounted_router.py::mount_router`` and their real dependencies, the
real token resolver with a personal access token stored in ``auth_tokens``,
and ``uvicorn.Server`` with ``lifespan="off"``. The full application lifespan
is never started.

The server, its database pool and every seeding call share one event loop in
one thread, because an asyncpg pool belongs to the loop that created it. The
tests themselves are synchronous: they run the binary as a subprocess.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
import hashlib
import logging
import os
from pathlib import Path
import re
import shutil
import socket
import subprocess
import threading
from uuid import uuid4

import asyncpg
import uvicorn

from tests._forge_fake import ForgeFake

REPO_ROOT = Path(__file__).resolve().parent.parent
CLI_DIR = REPO_ROOT / "cli"
SCHEMA = REPO_ROOT / "src/orchestrator/database/schema_current.sql"
VECTOR_MIGRATIONS = REPO_ROOT / "src/orchestrator/database/migrations/vector"


def build_binary(directory: Path) -> Path:
    """Build ``srw`` into ``directory``. A missing Go toolchain skips the
    module on a developer's machine and fails it where ``CI`` is set."""
    import pytest

    go = shutil.which("go")
    if go is None:
        if os.environ.get("CI"):
            raise AssertionError("the Go toolchain is missing in CI")
        pytest.skip("the Go toolchain is not installed")
    binary = directory / "srw"
    subprocess.run(
        [go, "build", "-o", str(binary), "."],
        cwd=CLI_DIR,
        check=True,
        env={**os.environ, "CGO_ENABLED": "0"},
    )
    return binary


@dataclass
class Result:
    code: int
    out: str
    err: str


class Installation:
    """A running server with its database, reachable from the test thread."""

    def __init__(self, postgres_url: str):
        self._postgres_url = postgres_url
        self._ready = threading.Event()
        self._failure: BaseException | None = None
        self.url = ""
        self.db = None
        #: The index of the knowledge bases, in a database of its own.
        self.vector = None
        self.forge = ForgeFake()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._server: uvicorn.Server | None = None
        self._thread = threading.Thread(target=self._run, daemon=True)

    def start(self) -> "Installation":
        self._thread.start()
        self._ready.wait(180)
        if self._failure is not None:
            raise self._failure
        if not self.url:
            raise AssertionError("the wire-test server did not start")
        return self

    def stop(self) -> None:
        if self._server is not None:
            self._server.should_exit = True
        self._thread.join(30)

    def _run(self) -> None:
        try:
            asyncio.run(self._serve())
        except BaseException as error:  # noqa: BLE001 - reported to the test thread
            self._failure = error
            self._ready.set()

    async def _serve(self) -> None:
        from pgvector.asyncpg import register_vector

        from orchestrator.database.migrate import run_migrations
        from orchestrator.database.postgres import PostgresDB

        name = "srw_cli_wire_" + uuid4().hex
        admin = await asyncpg.connect(self._postgres_url)
        await admin.execute(f'CREATE DATABASE "{name}"')
        await admin.execute(f'CREATE DATABASE "{name}_vector"')
        await admin.close()
        server_url = self._postgres_url.rsplit("/", 1)[0]
        async with asyncpg.create_pool(f"{server_url}/{name}_vector") as plain:
            await run_migrations(plain, VECTOR_MIGRATIONS)
        vector = await asyncpg.create_pool(
            f"{server_url}/{name}_vector", init=register_vector, min_size=1, max_size=4
        )
        db = PostgresDB(f"{server_url}/{name}")
        await db.connect()
        await db.execute(SCHEMA.read_text())
        db.manifest_runtime_image = "test.invalid/srw:installed"
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            port = probe.getsockname()[1]
        server = uvicorn.Server(
            uvicorn.Config(
                _application(db, vector, self.forge),
                host="127.0.0.1",
                port=port,
                log_level="warning",
                lifespan="off",
            )
        )
        self.db, self._loop, self._server = db, asyncio.get_running_loop(), server
        self.vector = vector
        task = asyncio.create_task(server.serve())
        while not server.started and not task.done():
            await asyncio.sleep(0.05)
        self.url = f"http://127.0.0.1:{port}"
        self._ready.set()
        await task
        await vector.close()
        await db.disconnect()

    def run(self, coroutine):
        """Run a coroutine on the server's loop (its database pool lives there)."""
        return asyncio.run_coroutine_threadsafe(coroutine, self._loop).result(60)

    def user(self, *, admin: bool = False, name: str = "Wire test user") -> str:
        row = self.run(
            self.db.fetchrow(
                "INSERT INTO users(display_name,email,is_approved,is_admin) "
                "VALUES($1,$2,TRUE,$3) RETURNING id",
                name,
                f"{uuid4().hex[:8]}@example.test",
                admin,
            )
        )
        return str(row["id"])

    def token(self, user_id: str, *scopes: str, name: str = "wire test") -> str:
        """A personal access token as the token routes store one."""
        token = "ak_" + uuid4().hex + uuid4().hex
        self.run(
            self.db.execute(
                "INSERT INTO auth_tokens (user_id, name, token_hash, token_prefix, "
                "kind, scopes, expires_at) VALUES ($1::uuid, $2, $3, $4, 'api', $5, "
                "now() + interval '90 days')",
                user_id,
                name,
                hashlib.sha256(token.encode("ascii")).hexdigest(),
                token[:12],
                list(scopes),
            )
        )
        return token


class _NoAuditStore:
    """The audit store of the wire tests: none is configured, so a run record
    says that SRW holds no model inputs for the work."""

    is_configured = False

    async def read_model_inputs_strict(self, work_id, *, since):
        from orchestrator.database.audit_store import AuditStoreOff

        raise AuditStoreOff()


def _scheduled_jobs(db):
    """The real routes for planned jobs, their real gates and the real store.
    Only the admission behind them is a stand-in that accepts every request:
    ``tests/test_scheduled_jobs_real_postgres.py`` runs the real one."""
    from types import SimpleNamespace

    from orchestrator.routers import scheduled_jobs as routes
    from orchestrator.routers.job_lifecycle import JobLifecycleRouteDependencies
    from orchestrator.security import access, auth
    from orchestrator.services import job_create_ingress
    from orchestrator.services.job_admission import JobAdmissionCheck
    from orchestrator.services.scheduled_jobs import ScheduledJobsDependencies

    async def accept(*, command, actor, origin):
        return JobAdmissionCheck(
            user_id=str(actor.principal["id"]),
            principal=actor.principal,
            project_id=str(command.project_id) if command.project_id else None,
            workspace_backend=None,
        )

    async def nothing(*_args, **_kwargs):
        return []

    lifecycle = JobLifecycleRouteDependencies(
        store=db,
        logger=logging.getLogger("wire"),
        is_internal_call=access.is_internal_call,
        require_approved_user=auth.require_approved_user,
        require_project_member=access.require_project_member,
        require_internal=access.require_internal,
        strip_raw_officer_claim_context=job_create_ingress.strip_raw_officer_claim_context,
        strip_public_job_reserved_markers=job_create_ingress.strip_public_job_reserved_markers,
        admit_job=nothing,
        job_admission_dependencies=lambda _request: None,
        graft_subjob_output=nothing,
    )
    return routes.ScheduledJobRouteDependencies(
        store=db,
        lifecycle=lifecycle,
        operations=lambda _request: ScheduledJobsDependencies(
            store=db,
            admit=nothing,
            notices=SimpleNamespace(resolve_source=nothing),
            check=accept,
        ),
    )


def _application(db, vector, forge):
    from orchestrator.routers import expert_catalog as expert_catalog_routes
    from orchestrator.routers import identity as identity_routes
    from orchestrator.routers import knowledge_bases as knowledge_routes
    from orchestrator.routers import manifests as manifest_routes
    from orchestrator.routers import me_legion as legion_routes
    from orchestrator.routers import run_records as run_record_routes
    from orchestrator.routers import scheduled_jobs as scheduled_job_routes
    from orchestrator.routers import version as version_routes
    from orchestrator.security import auth, access
    from orchestrator.routers import project_memories, project_officers
    from orchestrator.services.personal_memory import PersonalMemoryDependencies
    from shared.commit_turns import CommitTurns
    from unittest.mock import AsyncMock
    from orchestrator.services import knowledge_bases, knowledge_index
    from orchestrator.services.kb_changes import FeedMemory
    from orchestrator.services import legion as legion_service
    from orchestrator.services import run_record
    from orchestrator.services.config_overrides import looks_like_uuid
    from orchestrator.services.expert_catalog import ExpertCatalogService
    from orchestrator.services.expert_catalog_contracts import (
        ExpertCatalogDependencies,
        ExpertCatalogState,
    )
    from orchestrator.services.kb_task_registry import KbDatasourceTaskRegistry
    from orchestrator.services.manifest_resources import ManifestResourceService
    from orchestrator.services.manifests import ManifestService
    from tests._mounted_router import mount_router

    async def approved_user(request):
        return await auth.require_approved_user(request, db)

    manifests = manifest_routes.ManifestDependencies(
        service=ManifestService(),
        require_approved_user=approved_user,
        resources=ManifestResourceService(db),
    )
    # The real gates (job access, session owner, project member) are the
    # dataclass's defaults.
    run_records = run_record_routes.RunRecordDependencies(
        store=db,
        records=run_record.RunRecordReadDependencies(
            store=db, audit_reader=_NoAuditStore()
        ),
    )
    # The real caller gate (require_approved_user) is the dataclass's default.
    legion = legion_routes.MeLegionDependencies(
        store=db, legion=legion_service.LegionDependencies(store=db)
    )
    forge.add_repo("test-vault")
    # Without a system embedding: the search answers by words.
    knowledge = knowledge_routes.KnowledgeBasesDependencies(
        store=db,
        service=knowledge_bases.KnowledgeBaseDependencies(
            store=db,
            vector_db=vector,
            gitea_client=forge,
            logger=logging.getLogger("wire"),
            knowledge_index=knowledge_index.KnowledgeIndexDependencies(
                store=db,
                vector_db=vector,
                gitea_client=forge,
                logger=logging.getLogger("wire"),
                tasks=KbDatasourceTaskRegistry(),
                inject_system_kb_embedding_profile=AsyncMock(),
            ),
            turns=CommitTurns(),
        ),
        feeds=FeedMemory(),
    )
    officers = project_officers.ProjectOfficersDependencies(
        store=db,
        create_thread=AsyncMock(),
        require_project_member=access.require_project_member,
        require_project_owner=access.require_project_owner,
        memory=PersonalMemoryDependencies(store=db, forge=forge, enabled=lambda: False),
    )
    named_memories = project_memories.ProjectMemoriesDependencies(
        store=db, memory=officers.memory
    )
    # The stored experts alone: the bundled ones are files, read at a start.
    experts = expert_catalog_routes.ExpertCatalogRouteDependencies(
        catalog=ExpertCatalogService(
            ExpertCatalogDependencies(
                store=db,
                state=ExpertCatalogState(experts=[], library=[]),
                get_config_dir=lambda: REPO_ROOT / "config",
                load_settings_matrix=lambda _path: {},
                experts_enabled=lambda: True,
                account_defaults_layer=AsyncMock(return_value={}),
                visible_project_ids=access.user_visible_project_ids,
                with_validated_tool_overrides=lambda override: override,
                looks_like_uuid=looks_like_uuid,
                forge=forge,
            )
        ),
        authoring=None,
        require_approved_user=approved_user,
        require_admin=AsyncMock(),
        require_project_member=access.require_project_member,
        require_project_owner=access.require_project_owner,
        write_policy_factory=lambda _request: None,
    )
    return mount_router(
        expert_catalog_routes.router,
        project_officers.router,
        project_memories.router,
        manifest_routes.router,
        identity_routes.router,
        version_routes.router,
        run_record_routes.router,
        legion_routes.router,
        knowledge_routes.router,
        scheduled_job_routes.router,
        factories={
            "knowledge_bases_dependencies_factory": lambda: knowledge,
            "expert_catalog_dependencies_factory": lambda: experts,
            "manifest_dependencies_factory": lambda: manifests,
            "project_officers_dependencies_factory": lambda: officers,
            "project_memories_dependencies_factory": lambda: named_memories,
            "run_record_dependencies_factory": lambda: run_records,
            "me_legion_dependencies_factory": lambda: legion,
            "scheduled_job_route_dependencies_factory": lambda: _scheduled_jobs(db),
            "identity_dependencies_factory": lambda: (
                identity_routes.IdentityDependencies(store=db)
            ),
            "version_dependencies_factory": lambda: (
                version_routes.VersionDependencies(store=db)
            ),
        },
    )


class Srw:
    """The binary, in environment mode against one installation."""

    def __init__(self, binary: Path, installation: Installation, home: Path):
        self.binary, self.installation, self.home = binary, installation, home

    def __call__(self, token: str, *args: str, stdin: str = "") -> Result:
        done = subprocess.run(
            [str(self.binary), *args],
            input=stdin,
            capture_output=True,
            text=True,
            timeout=120,
            env={
                "HOME": str(self.home),
                "PATH": os.environ.get("PATH", ""),
                "SRW_API_URL": self.installation.url,
                "SRW_TOKEN": token,
            },
        )
        assert token not in done.stdout + done.stderr, "the token was printed"
        return Result(done.returncode, done.stdout, done.stderr)


def postgres_url(container) -> str:
    return re.sub(
        r"^postgresql\+\w+://", "postgresql://", container.get_connection_url()
    )
