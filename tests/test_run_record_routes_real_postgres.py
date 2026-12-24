"""The run record routes, against real PostgreSQL databases and real gates.

One ``postgres:16`` container holds the application database
(``schema_current.sql``, copied from a template per test) and an audit
database migrated by the real runner, with rows written by the real
``LLMArchiver``. Callers authenticate with personal access tokens through the
real token resolver, so the gates (``require_job_access``,
``require_thread_owner``, ``require_project_member``) and the route scope
table run as in production. Snapshots are written by ``ManifestStore``,
starts by ``record_start``.

Nothing in a record may be resolved again: every resolver of configuration
or connectors fails the test if called.

Skips cleanly without testcontainers[postgres] or a container runtime.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import UUID, uuid4

import asyncpg
import httpx
import pytest
import pytest_asyncio
import rfc8785

pytest.importorskip("testcontainers.postgres")

from langchain_core.messages import AIMessage, HumanMessage, SystemMessage  # noqa: E402

from agent.core.archiver import LLMArchiver  # noqa: E402
from agent.database.audit_writer import SyncAuditWriter  # noqa: E402
from orchestrator.database.audit_store import AuditStore  # noqa: E402
from orchestrator.database.migrate import run_migrations  # noqa: E402
from orchestrator.database.postgres import MIGRATIONS_AUDIT_DIR, PostgresDB  # noqa: E402
from orchestrator.routers import run_records as run_record_routes  # noqa: E402
from orchestrator.security import access  # noqa: E402
from orchestrator.services import (  # noqa: E402
    agent_datasource_payload,
    config_resolver,
    connector_secrets,
)
from orchestrator.services import run_record as rr  # noqa: E402
from orchestrator.services.manifest_store import (  # noqa: E402
    RENDERED_BY_ANNOTATION,
    ManifestStore,
)
from orchestrator.services.run_record_scrub import delivered_changes  # noqa: E402
from orchestrator.services.run_record_starts import (  # noqa: E402
    StartRecord,
    record_start,
    start_key,
)
from tests._mounted_router import mount_router  # noqa: E402

pytestmark = pytest.mark.asyncio

SCHEMA = (
    Path(__file__).resolve().parents[1]
    / "src"
    / "orchestrator"
    / "database"
    / "schema_current.sql"
)
IMAGE = "postgres:16"
TEMPLATE = "run_record_template"
#: When starts are recorded from in every test database.
COVERAGE_FROM = datetime(2026, 1, 1, tzinfo=timezone.utc)
PREFIX = len(b'{"digest":"sha256:') + 64 + len(b'","record":')

LONG_PROMPT = "You are a careful worker who keeps notes. " * 60
DAY_1 = "2026-12-03 (Thursday, UTC)"
DAY_2 = "2026-12-04 (Friday, UTC)"
TOOLS = [
    {
        "type": "function",
        "function": {
            "name": "read_file",
            "description": "Read a file from the workspace. " * 40,
            "parameters": {"type": "object", "properties": {"path": {}}},
        },
    }
]
BUILD_A = {
    "release": "0.5.0",
    "revision": "f214aba37",
    "image_id": "ghcr.io/srw/srw-orchestrator@sha256:" + "a1" * 32,
    "digest": "sha256:" + "a1" * 32,
    "pullable": True,
    "registry_scope": "remote",
    "reason": None,
}
BUILD_B = {**BUILD_A, "release": "0.5.1", "digest": "sha256:" + "b2" * 32}

#: Seeded secrets: none may appear in any record body.
SEEDED = {
    "model_api_key": "sk-model-seeded-7f3a",
    "connector_password": "connector-pw-seeded-91c2",
    "url_userinfo": "urlpass-seeded-4b1d",
    "url_token": "urltok-seeded-6e0f",
    "caller_header": "Bearer hdr-seeded-2a77",
    "aux_api_key": "aux-seeded-58d0",
    "reranker_api_key": "rerank-seeded-0c3e",
    "pin": "PIN-SEEDED-PEM",
}
MODEL_HOST = "models.example.test"
BASE_URL = (
    f"https://user:{SEEDED['url_userinfo']}@{MODEL_HOST}/v1?token={SEEDED['url_token']}"
)


# --- Containers and databases ---------------------------------------------------


def _url(container) -> str:
    return re.sub(
        r"^postgresql\+\w+://", "postgresql://", container.get_connection_url()
    )


def _with_db(dsn: str, name: str) -> str:
    return dsn.rsplit("/", 1)[0] + "/" + name


@pytest.fixture(scope="module")
def server():
    from testcontainers.postgres import PostgresContainer

    container = PostgresContainer(IMAGE)
    try:
        container.start()
    except Exception as exc:
        pytest.skip(f"no container runtime for testcontainers: {exc}")
    try:
        dsn = _url(container)

        async def setup() -> None:
            admin = await asyncpg.connect(dsn)
            try:
                await admin.execute(f'CREATE DATABASE "{TEMPLATE}"')
                await admin.execute('CREATE DATABASE "run_record_audit"')
            finally:
                await admin.close()
            conn = await asyncpg.connect(_with_db(dsn, TEMPLATE))
            try:
                await conn.execute(SCHEMA.read_text())
            finally:
                await conn.close()
            pool = await asyncpg.create_pool(
                _with_db(dsn, "run_record_audit"), min_size=1, max_size=2
            )
            try:
                await run_migrations(pool, MIGRATIONS_AUDIT_DIR)
            finally:
                await pool.close()

        asyncio.run(setup())
        yield dsn
    finally:
        container.stop()


@pytest_asyncio.fixture
async def db(server):
    """A fresh application database for one test, copied from the template."""
    name = f"rr_{uuid4().hex[:12]}"
    admin = await asyncpg.connect(server)
    try:
        await admin.execute(f'CREATE DATABASE "{name}" TEMPLATE "{TEMPLATE}"')
    finally:
        await admin.close()
    store = PostgresDB(
        connection_string=_with_db(server, name), min_connections=1, max_connections=6
    )
    await store.connect()
    # Starts are recorded from COVERAGE_FROM: the ledger's row and one start
    # of an unrelated job at that moment.
    sentinel = uuid4()
    await store.execute(
        "INSERT INTO schema_migrations (filename, checksum, execution_ms, applied_at) "
        "VALUES ('0591_run_record_starts.sql', 'x', 1, $1)",
        COVERAGE_FROM,
    )
    await store.execute(
        "INSERT INTO jobs (id, description, status, created_at) "
        "VALUES ($1, 'sentinel', 'completed', $2)",
        sentinel,
        COVERAGE_FROM,
    )
    await store.execute(
        "INSERT INTO run_record_starts (job_id, lane, start_kind, start_key, started_at) "
        "VALUES ($1, 'pinned', 'start', $2, $3)",
        sentinel,
        start_key("sentinel"),
        COVERAGE_FROM,
    )
    try:
        yield store
    finally:
        # Let fire-and-forget token touches finish before the pool goes.
        await asyncio.sleep(0.05)
        await store.close()
        admin = await asyncpg.connect(server)
        try:
            await admin.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
        finally:
            await admin.close()


@pytest_asyncio.fixture
async def audit(server):
    store = AuditStore(_with_db(server, "run_record_audit"))
    await store.connect()
    assert store.is_available and store.is_configured
    try:
        yield store
    finally:
        await store.disconnect()


@pytest.fixture
def archiver(server):
    writer = SyncAuditWriter(_with_db(server, "run_record_audit"))
    yield LLMArchiver(writer=writer)
    writer.close()


@pytest.fixture(autouse=True)
def never_resolve(monkeypatch):
    """A record reads what was stored; resolving anything again fails."""

    def refuse(name):
        def _refused(*args, **kwargs):
            pytest.fail(f"a run record called {name}")

        return _refused

    monkeypatch.setattr(config_resolver, "resolve_config", refuse("resolve_config"))
    for name in ("resolve_datasources_for_job", "resolve_datasources_for_thread"):
        monkeypatch.setattr(PostgresDB, name, refuse(name))
    monkeypatch.setattr(
        connector_secrets,
        "read_connector_credentials",
        refuse("read_connector_credentials"),
    )
    for name in ("build_datasources_payload", "build_datasources_payload_with_facts"):
        monkeypatch.setattr(agent_datasource_payload, name, refuse(name))


# --- The world a test reads -----------------------------------------------------


class World:
    def __init__(self, db: PostgresDB, audit_reader):
        self.db = db
        self.audit_reader = audit_reader
        self.now = datetime.now(timezone.utc)

    def app(self):
        deps = run_record_routes.RunRecordDependencies(
            store=self.db,
            records=rr.RunRecordReadDependencies(
                store=self.db, audit_reader=self.audit_reader, now=lambda: self.now
            ),
            require_job_access=access.require_job_access,
            require_thread_owner=access.require_thread_owner,
            require_project_member=access.require_project_member,
            require_personal_scope=access.require_personal_scope,
            require_token_scopes=access.require_token_scopes,
        )
        return mount_router(
            run_record_routes.router,
            factories={"run_record_dependencies_factory": lambda: deps},
        )

    async def get(self, path, token, **params):
        transport = httpx.ASGITransport(app=self.app())
        async with httpx.AsyncClient(
            transport=transport, base_url="http://srw.test"
        ) as client:
            return await client.get(
                path, params=params, headers={"Authorization": f"Bearer {token}"}
            )

    async def user(self, *, admin=False) -> str:
        return str(
            await self.db.fetchval(
                "INSERT INTO users (display_name, email, is_approved, is_admin) "
                "VALUES ($1, $2, TRUE, $3) RETURNING id",
                "Run record user",
                f"{uuid4().hex[:10]}@example.test",
                admin,
            )
        )

    async def token(self, user_id: str, *scopes: str) -> str:
        token = "ak_" + uuid4().hex + uuid4().hex
        await self.db.execute(
            "INSERT INTO auth_tokens (user_id, name, token_hash, token_prefix, kind, "
            "scopes, expires_at) VALUES ($1::uuid, 'run record', $2, $3, 'api', $4, "
            "now() + interval '1 day')",
            user_id,
            hashlib.sha256(token.encode("ascii")).hexdigest(),
            token[:12],
            list(scopes),
        )
        return token

    async def project(self, owner: str, *members: tuple[str, str]) -> str:
        project_id = str(
            await self.db.fetchval(
                "INSERT INTO projects (name) VALUES ($1) RETURNING id",
                f"thesis-{uuid4().hex[:6]}",
            )
        )
        for user_id, role in ((owner, "owner"), *members):
            await self.db.execute(
                "INSERT INTO project_members (project_id, user_id, role) "
                "VALUES ($1::uuid, $2::uuid, $3)",
                project_id,
                user_id,
                role,
            )
        return project_id

    async def job(
        self,
        owner: str,
        project_id: str | None,
        *,
        created_at: datetime | None = None,
        status: str = "completed",
        resolved_config: dict | None = None,
        config_override: dict | None = None,
    ) -> UUID:
        job_id = uuid4()
        await self.db.execute(
            "INSERT INTO jobs (id, description, status, user_id, project_id, "
            "created_at, config_override, resolved_config, config_name) "
            "VALUES ($1, 'Summarise the field notes.', $2, $3::uuid, $4::uuid, $5, "
            "$6::jsonb, $7::jsonb, 'worker_base')",
            job_id,
            status,
            owner,
            project_id,
            # Before the export's bound (``self.now``) unless a test says.
            created_at or self.now - timedelta(minutes=1),
            json.dumps(config_override) if config_override is not None else None,
            json.dumps(resolved_config) if resolved_config is not None else None,
        )
        return job_id

    async def thread(self, owner: str, project_id: str | None, **changes) -> UUID:
        thread_id = uuid4()
        values = {
            "status": "idle",
            "kind": "session",
            "created_at": self.now - timedelta(minutes=1),
        }
        values.update(changes)
        await self.db.execute(
            "INSERT INTO threads (id, user_id, project_id, status, kind, created_at, "
            "config_name, metadata) VALUES ($1, $2::uuid, $3::uuid, $4, $5, $6, "
            "'session_base', $7::jsonb)",
            thread_id,
            owner,
            project_id,
            values["status"],
            values["kind"],
            values["created_at"],
            json.dumps({"config_override": {"llm": {"model": "deepseek-v4-flash"}}}),
        )
        return thread_id

    async def connector(self, project_id: str) -> UUID:
        """A connector with a password, linked to the project; nothing in a
        record reads it."""
        connector_id = uuid4()
        await self.db.execute(
            "INSERT INTO datasources (id, name, type, connection_url) "
            "VALUES ($1, $2, 'postgresql', $3)",
            connector_id,
            f"notes-{connector_id.hex[:6]}",
            f"postgresql://notes:{SEEDED['connector_password']}@db.example.test/notes",
        )
        return connector_id

    async def snapshot(
        self,
        work_kind: str,
        work_id: UUID,
        owner: str,
        project_ids: list[str],
        *,
        rendered_by=BUILD_A,
        prompt=LONG_PROMPT,
        connector_id: UUID | None = None,
    ) -> dict:
        doc = snapshot_document(
            work_kind, work_id, rendered_by=rendered_by, prompt=prompt
        )
        if connector_id is not None:
            doc["spec"]["execution"]["connectors"] = {
                f"source-{connector_id}": {
                    "inline": {
                        "driver": "srw.datasource/v1",
                        "config": {
                            "datasourceId": str(connector_id),
                            "policyRevision": 1,
                        },
                    }
                }
            }
        return await ManifestStore(self.db).freeze_execution(
            work_kind=work_kind,
            work_id=str(work_id),
            document=doc,
            resolved=doc,
            revision="rev-1",
            dependencies=[{"uid": "expert-1", "revision": "r1"}],
            owner_id=owner,
            project_ids=project_ids,
            harness_adapter="srw/v1",
        )

    async def next_generation(self, thread_id, owner, project_ids, **changes):
        doc = snapshot_document("Session", thread_id, **changes)
        async with self.db.acquire() as conn:
            async with conn.transaction():
                return await ManifestStore(self.db).update_session_execution(
                    work_id=str(thread_id),
                    document=doc,
                    resolved=doc,
                    revision="rev-2",
                    dependencies=[{"uid": "expert-1", "revision": "r1"}],
                    owner_id=owner,
                    project_ids=project_ids,
                    harness_adapter="srw/v1",
                    conn=conn,
                )

    async def start(self, *, job_id=None, thread_id=None, execution=None, **changes):
        stored = {"agent": {"llm": {"model": "deepseek-v4-flash"}}}
        delivered = {
            "agent": {
                "llm": {
                    "model": "deepseek-v4-flash",
                    "base_url": BASE_URL,
                    "api_key": SEEDED["model_api_key"],
                    "extra_headers": {"Authorization": SEEDED["caller_header"]},
                },
                "datasources": [
                    {
                        "connection_url": (
                            "postgresql://notes:"
                            f"{SEEDED['connector_password']}@db.example.test/notes"
                        ),
                        "password": SEEDED["connector_password"],
                    }
                ],
            }
        }
        values = {
            "lane": "pinned" if job_id else "session_pinned",
            "start_kind": "start" if job_id else "attach",
            "start_key": start_key(uuid4().hex),
            "job_id": job_id,
            "thread_id": thread_id,
            "execution_id": execution["id"] if execution else None,
            "execution_generation": execution["generation"] if execution else None,
            "execution_revision": execution["revision"] if execution else None,
            "delivery_path": "snapshot" if execution else "flat",
            "agent": {
                "agent_id": str(uuid4()),
                "build_sha": "abc1234",
                "image": "ghcr.io/srw/srw-agent:sha-abc1234",
                "reported_by": "agents_row",
                "ownership_confirmed": True,
            },
            "images": [
                {
                    "role": "agent",
                    "container": "agent",
                    "requested_image": "ghcr.io/srw/srw-agent:sha-abc1234",
                    "image_id": "ghcr.io/srw/srw-agent@sha256:" + "c3" * 32,
                    "digest": "sha256:" + "c3" * 32,
                    "repository": "ghcr.io/srw/srw-agent",
                    "pullable": True,
                    "registry_scope": "remote",
                    "reason": None,
                    "source": "observed",
                    "node_name": "node-1",
                }
            ],
            "orchestrator": BUILD_A,
            "workspace": {"backend": "container", "pod_uid": str(uuid4())},
            "network": {"tier": "internet-only", "public_internet": True},
            "delivered": delivered_changes(stored, delivered),
            "model_routes": [{"slot": "llm", "model": "deepseek-v4-flash"}],
            "connectors": [
                {
                    "connector_id": "b-connector",
                    "name_seen": "notes",
                    "delivered": True,
                },
                {
                    "connector_id": "a-connector",
                    "name_seen": "mail",
                    "delivered": False,
                },
            ],
        }
        values.update(changes)
        assert await record_start(self.db, StartRecord(**values))

    def archive(self, archiver, work_id, *, day=DAY_1, tools=TOOLS):
        rid = archiver.archive(
            str(work_id),
            "universal",
            [
                SystemMessage(f"{LONG_PROMPT}\n\nCurrent date: {day}"),
                HumanMessage("go"),
            ],
            AIMessage(
                "ok",
                response_metadata={
                    "model_name": "deepseek-v4-flash-0928",
                    "finish_reason": "tool_calls",
                },
            ),
            "deepseek-v4-flash",
            tool_schemas=tools,
        )
        assert isinstance(rid, int)


def snapshot_document(work_kind, work_id, *, rendered_by=BUILD_A, prompt=LONG_PROMPT):
    """An SRW snapshot document carrying every credential a careless writer
    could leave in it; the record must scrub them all."""
    blob = {
        "agent": {
            "llm": {
                "model": "deepseek-v4-flash",
                "base_url": BASE_URL,
                "api_key": SEEDED["model_api_key"],
                "tls_pinned_cert": SEEDED["pin"],
                "extra_headers": {
                    "Authorization": SEEDED["caller_header"],
                    "Anthropic-Beta": "context-1m-2025-08-07",
                },
            }
        },
        "prompts": {"systemprompt": prompt, "persona": "Plain and short."},
        "instructions": {"todo_guide": "Keep the list short."},
        "model_family": "deepseek",
    }
    annotations = {"srw.io/work-kind": work_kind}
    if rendered_by is not None:
        annotations[RENDERED_BY_ANNOTATION] = json.dumps(
            rendered_by, sort_keys=True, separators=(",", ":")
        )
    return {
        "apiVersion": "srw/v1alpha1",
        "kind": "Job",
        "metadata": {
            "name": f"{work_kind.lower()}-{work_id}",
            "annotations": annotations,
        },
        "spec": {
            "task": {"text": "Summarise the field notes."},
            "execution": {
                "expert": {
                    "inline": {
                        "runtime": {
                            "image": "test.invalid/srw:installed",
                            "adapter": "srw/v1",
                            "config": {
                                "format": "srw/resolved-config-v1",
                                "config_name": "worker_base",
                                "resolved": blob,
                                "policy": {},
                            },
                        }
                    }
                },
                "workspace": None,
                "connectors": {},
            },
        },
    }


def envelope(response) -> dict:
    assert response.status_code == 200, response.text
    return json.loads(response.content)


def check_digest(body: bytes) -> str:
    sliced = body[PREFIX : body.rindex(b',"texts":')]
    digest = "sha256:" + hashlib.sha256(sliced).hexdigest()
    assert json.loads(body)["digest"] == digest
    return digest


def assert_no_secret(body: bytes) -> None:
    text = body.decode("utf-8")
    for name, secret in SEEDED.items():
        assert secret not in text, name
    assert MODEL_HOST in text


@pytest_asyncio.fixture
async def world(db, audit):
    return World(db, audit)


# --- One job ---------------------------------------------------------------------


async def test_owner_member_and_admin_get_the_same_bytes_and_a_stranger_none(
    world, archiver
):
    owner, member, admin, stranger = (
        await world.user(),
        await world.user(),
        await world.user(admin=True),
        await world.user(),
    )
    project = await world.project(owner, (member, "viewer"))
    connector = await world.connector(project)
    job = await world.job(owner, project, config_override={"llm": {"model": "m"}})
    execution = await world.snapshot(
        "Job", job, owner, [project], connector_id=connector
    )
    await world.start(job_id=job, execution=execution)
    world.archive(archiver, job, day=DAY_1)
    world.archive(archiver, job, day=DAY_2)
    path = f"/api/jobs/{job}/run-record"

    bodies = []
    for user, scopes in (
        (owner, ("jobs:read",)),
        (member, ("jobs:read",)),
        (admin, ("admin",)),
    ):
        response = await world.get(path, await world.token(user, *scopes))
        assert response.status_code == 200, response.text
        assert response.headers["content-type"] == "application/json"
        assert response.headers["cache-control"] == "private, no-store"
        assert response.headers["content-disposition"] == (
            f'attachment; filename="run-record-{job}.json"'
        )
        digest = check_digest(response.content)
        assert response.headers["etag"] == f'"{digest}"'
        bodies.append(response.content)
    assert bodies[0] == bodies[1] == bodies[2]

    denied = await world.get(path, await world.token(stranger, "jobs:read"))
    assert denied.status_code == 403
    missing = await world.get(
        f"/api/jobs/{uuid4()}/run-record", await world.token(owner, "jobs:read")
    )
    assert missing.status_code == 404


async def test_the_record_holds_what_was_stored_and_no_secret(world, archiver):
    owner = await world.user()
    project = await world.project(owner)
    connector = await world.connector(project)
    job = await world.job(
        owner,
        project,
        config_override={"llm": {"model": "m", "api_key": SEEDED["model_api_key"]}},
    )
    execution = await world.snapshot(
        "Job", job, owner, [project], connector_id=connector
    )
    await world.start(job_id=job, execution=execution)
    world.archive(archiver, job, day=DAY_1)
    world.archive(archiver, job, day=DAY_2)
    token = await world.token(owner, "jobs:read")

    first = await world.get(f"/api/jobs/{job}/run-record", token)
    second = await world.get(f"/api/jobs/{job}/run-record", token)
    assert first.content == second.content
    assert_no_secret(first.content)
    document = envelope(first)
    record, texts = document["record"], document["texts"]
    for key, body in texts.items():
        assert key == "sha256:" + hashlib.sha256(body.encode()).hexdigest()
        assert len(body.encode()) >= rr.TEXT_THRESHOLD

    assert record["format"] == "srw/run-record-v1"
    assert record["work"]["id"] == str(job) and record["work"]["final"] is True
    resolved = record["config"]["resolved"]
    assert resolved["source"] == "snapshot"
    assert resolved["execution_id"] == str(execution["id"])
    (gen,) = resolved["generations"]
    assert gen["revision"] == "rev-1" and gen["generation"] == 1
    blob = gen["document"]["spec"]["execution"]["expert"]["inline"]["runtime"][
        "config"
    ]["resolved"]
    assert blob["agent"]["llm"]["base_url"] == f"https://{MODEL_HOST}/v1"
    assert texts[blob["prompts"]["systemprompt"]["$text"]] == LONG_PROMPT
    assert record["config"]["rendered_by"] == [
        {"generation": 1, "orchestrator": BUILD_A, "texts_from_generation": 1}
    ]

    (start,) = record["starts"]
    assert start["execution_revision"] == "rev-1"
    assert start["delivery_path"] == "snapshot"
    assert start["images"][0]["digest"] == "sha256:" + "c3" * 32
    assert [c["connector_id"] for c in start["connectors"]] == [
        "a-connector",
        "b-connector",
    ]
    assert "/agent/llm/base_url" in start["delivered"]["set"]

    (variant,) = record["model_inputs"]["main"]
    assert variant["calls"] == 2
    assert variant["dates"] == [DAY_1, DAY_2]
    system = texts[variant["system_message"]["$text"]]
    assert system == f"{LONG_PROMPT}\n\nCurrent date: <date>"
    tools_text = texts[variant["tools"]["$text"]]
    assert json.loads(tools_text) == TOOLS
    assert record["model_inputs"]["returned_models"] == [
        {
            "calls": 2,
            "requested": "deepseek-v4-flash",
            "returned": "deepseek-v4-flash-0928",
        }
    ]
    assert record["coverage"] == {
        "starts_recorded_from": "2026-01-01T00:00:00.000000Z",
        "earlier_starts": "none",
    }


@pytest.mark.parametrize("kind", ["job", "session"])
async def test_run_record_includes_structured_mail_metadata(world, kind):
    owner = await world.user()
    if kind == "job":
        run_id = await world.job(owner, None)
        path = f"/api/jobs/{run_id}/run-record"
        token = await world.token(owner, "jobs:read")
    else:
        run_id = await world.thread(owner, None)
        path = f"/api/persistent/threads/{run_id}/run-record"
        token = await world.token(owner, "chat:read")
    await world.db.execute(
        """INSERT INTO mail_submissions
           (run_id,connector_id,digest,message_id,recipients,subject,attachments,state)
           VALUES ($1,$2,'test','<a@example.test>','["buyer@example.test"]','Hello',
                   '[{"name":"offer.pdf","size":10,"sha256":"abc"}]','sent')""",
        run_id,
        uuid4(),
    )
    (entry,) = envelope(await world.get(path, token))["record"]["mail"]
    assert entry["recipients"] == ["buyer@example.test"]
    assert entry["attachments"][0]["size"] == 10
    assert "body" not in entry


async def test_a_token_needs_the_scope_of_what_it_reads(world):
    owner = await world.user()
    job = await world.job(owner, None)
    thread = await world.thread(owner, None)
    chat_only = await world.token(owner, "chat:read")
    jobs_only = await world.token(owner, "jobs:read")

    assert (
        await world.get(f"/api/jobs/{job}/run-record", chat_only)
    ).status_code == 403
    assert (
        await world.get(f"/api/jobs/{job}/run-record", jobs_only)
    ).status_code == 200
    thread_path = f"/api/persistent/threads/{thread}/run-record"
    assert (await world.get(thread_path, jobs_only)).status_code == 403
    assert (await world.get(thread_path, chat_only)).status_code == 200


async def test_audit_store_off_unreachable_and_empty(db, world):
    owner = await world.user()
    job = await world.job(owner, None)
    token = await world.token(owner, "jobs:read")
    path = f"/api/jobs/{job}/run-record"

    empty = envelope(await world.get(path, token))
    assert empty["record"]["model_inputs"] is None
    assert {"what": "model_inputs", "why": "no_rows"} in empty["record"]["not_recorded"]

    world.audit_reader = AuditStore(dsn=None)
    off = envelope(await world.get(path, token))
    assert {"what": "model_inputs", "why": "audit_store_off"} in off["record"][
        "not_recorded"
    ]
    for key in ("work", "config", "starts", "coverage"):
        assert off["record"][key] == empty["record"][key]

    unreachable = AuditStore("postgresql://srw:nothing@127.0.0.1:1/srw_audit")
    await unreachable.connect()
    world.audit_reader = unreachable
    response = await world.get(path, token)
    assert response.status_code == 503
    assert "audit store" in response.json()["detail"]


async def test_historical_jobs_get_a_record_with_what_exists(world):
    owner = await world.user()
    token = await world.token(owner, "jobs:read")
    before = COVERAGE_FROM - timedelta(days=30)

    # A snapshot from before starts were recorded, never started since.
    old_snapshot = await world.job(owner, None, created_at=before)
    await world.snapshot("Job", old_snapshot, owner, [], rendered_by=None)
    record = envelope(await world.get(f"/api/jobs/{old_snapshot}/run-record", token))[
        "record"
    ]
    assert record["starts"] == []
    assert record["coverage"]["earlier_starts"] == "unknown"
    assert record["config"]["resolved"]["source"] == "snapshot"
    assert record["config"]["rendered_by"][0]["orchestrator"] is None
    assert {
        "what": "config.rendered_by",
        "why": "snapshot_without_rendered_by",
        "refs": ["generation:1"],
    } in record["not_recorded"]

    # Only the configuration the agent froze at dispatch.
    frozen = {
        "agent": {
            "llm": {"model": "deepseek-v4-flash", "base_url": BASE_URL},
            "auxiliary": {"model": "small", "api_key": SEEDED["aux_api_key"]},
            "memory": {"reranker": {"api_key": SEEDED["reranker_api_key"]}},
            "shell": {"tls_pinned_cert": SEEDED["pin"]},
        },
        "prompts": {"systemprompt": "short"},
    }
    freeze_only = await world.job(
        owner, None, created_at=before, resolved_config=frozen
    )
    response = await world.get(f"/api/jobs/{freeze_only}/run-record", token)
    assert_no_secret(response.content)
    resolved = envelope(response)["record"]["config"]["resolved"]
    assert resolved["source"] == "dispatch_freeze"
    assert resolved["config"]["agent"]["auxiliary"] == {"model": "small"}

    # Neither.
    bare = await world.job(owner, None, created_at=before)
    record = envelope(await world.get(f"/api/jobs/{bare}/run-record", token))["record"]
    assert record["config"]["resolved"] is None
    assert {
        "what": "config.resolved",
        "why": "no_snapshot_and_no_dispatch_freeze",
    } in record["not_recorded"]


# --- One session -----------------------------------------------------------------


async def test_a_session_with_two_generations(world, archiver):
    owner, admin, other = (
        await world.user(),
        await world.user(admin=True),
        await world.user(),
    )
    project = await world.project(owner, (other, "editor"))
    thread = await world.thread(owner, project)
    first = await world.snapshot(
        "Session", thread, owner, [project], rendered_by=BUILD_A
    )
    await world.start(thread_id=thread, execution=first)
    # A settings change on another orchestrator build: same texts.
    second = await world.next_generation(thread, owner, [project], rendered_by=BUILD_B)
    assert second["generation"] == 2
    await world.start(thread_id=thread, execution=second, start_kind="attach")
    world.archive(archiver, thread)
    path = f"/api/persistent/threads/{thread}/run-record"

    owner_body = (await world.get(path, await world.token(owner, "chat:read"))).content
    admin_body = (await world.get(path, await world.token(admin, "admin"))).content
    assert owner_body == admin_body
    check_digest(owner_body)
    assert_no_secret(owner_body)
    # Sessions are personal: a member of the project is not their reader.
    denied = await world.get(path, await world.token(other, "chat:read"))
    assert denied.status_code == 403

    record = json.loads(owner_body)["record"]
    assert record["work"]["kind"] == "session" and record["work"]["final"] is False
    generations = record["config"]["resolved"]["generations"]
    assert [g["generation"] for g in generations] == [1, 2]
    assert record["config"]["rendered_by"] == [
        {"generation": 1, "orchestrator": BUILD_A, "texts_from_generation": 1},
        {"generation": 2, "orchestrator": BUILD_B, "texts_from_generation": 1},
    ]
    assert [s["execution_generation"] for s in record["starts"]] == [1, 2]
    assert {"what": "audit_receipts", "why": "sessions_write_no_receipt"} in record[
        "not_recorded"
    ]


# --- Project export --------------------------------------------------------------


def parse_page(body: bytes):
    texts, records = {}, []
    for line in body.split(b"\n")[:-1]:
        item = json.loads(line)
        assert line == rfc8785.dumps(item)
        if item["type"] == "text":
            assert item["sha256"] not in texts, "a text is sent once per page"
            texts[item["sha256"]] = item["body"]
        else:
            records.append((line, item))
    assert body.endswith(b"\n")
    return texts, records


async def test_a_project_export_pages_by_cursor_and_holds_its_bound(world, archiver):
    owner, member, stranger = await world.user(), await world.user(), await world.user()
    project = await world.project(owner, (member, "viewer"))
    base = world.now - timedelta(hours=1)
    jobs = []
    for index in range(5):
        job = await world.job(
            owner, project, created_at=base + timedelta(minutes=index)
        )
        await world.snapshot("Job", job, owner, [project])
        world.archive(archiver, job)
        jobs.append(job)
    await world.job(owner, None, created_at=base)  # another project's (none)
    token = await world.token(member, "jobs:read")
    path = f"/api/projects/{project}/run-records"

    seen, cursor, pages = [], None, 0
    while True:
        params = {"limit": 2}
        if cursor:
            params["cursor"] = cursor
        response = await world.get(path, token, **params)
        assert response.status_code == 200, response.text
        assert response.headers["content-type"] == "application/x-ndjson"
        assert response.headers["cache-control"] == "private, no-store"
        texts, records = parse_page(response.content)
        pages += 1
        for line, item in records:
            # Each record's bytes are those of the single download, and every
            # text it references came earlier in the page.
            single = await world.get(
                f"/api/jobs/{item['record']['work']['id']}/run-record", token
            )
            single_body = single.content
            record_bytes = single_body[PREFIX : single_body.rindex(b',"texts":')]
            assert record_bytes in line
            assert item["digest"] == json.loads(single_body)["digest"]
            for key in json.loads(single_body)["texts"]:
                assert key in texts
            seen.append(UUID(item["record"]["work"]["id"]))
        cursor = response.headers.get("x-next-cursor")
        if pages == 1:
            # Work created after the first page is not part of this export.
            await world.job(owner, project, created_at=world.now + timedelta(seconds=1))
            # The five jobs share one system prompt: sent once in this page.
            assert len(records) == 2
        if cursor is None:
            break
    assert seen == jobs
    assert pages == 3

    # The cursor fixes the export's arguments; a stranger gets nothing.
    first = await world.get(path, token, limit=2)
    cursor = first.headers["x-next-cursor"]
    changed = await world.get(
        path, token, cursor=cursor, since=(base - timedelta(days=1)).isoformat()
    )
    assert changed.status_code == 400
    assert (await world.get(path, token, cursor="garbage!")).status_code == 400
    other_project = await world.project(owner)
    assert (
        await world.get(
            f"/api/projects/{other_project}/run-records", token, cursor=cursor
        )
    ).status_code == 403
    assert (
        await world.get(path, await world.token(stranger, "jobs:read"))
    ).status_code == 403


async def test_a_session_export_lists_the_callers_own_sessions(world):
    owner, member = await world.user(), await world.user()
    project = await world.project(owner, (member, "editor"))
    mine = await world.thread(member, project)
    await world.thread(owner, project)
    path = f"/api/projects/{project}/run-records"

    no_chat = await world.get(
        path, await world.token(member, "jobs:read"), kind="session"
    )
    assert no_chat.status_code == 403
    response = await world.get(
        path, await world.token(member, "jobs:read", "chat:read"), kind="session"
    )
    _, records = parse_page(response.content)
    assert [item["record"]["work"]["id"] for _, item in records] == [str(mine)]


async def test_an_export_answers_503_when_the_audit_store_cannot_be_read(world):
    owner = await world.user()
    project = await world.project(owner)
    await world.job(owner, project)
    unreachable = AuditStore("postgresql://srw:nothing@127.0.0.1:1/srw_audit")
    await unreachable.connect()
    world.audit_reader = unreachable
    response = await world.get(
        f"/api/projects/{project}/run-records", await world.token(owner, "jobs:read")
    )
    assert response.status_code == 503
