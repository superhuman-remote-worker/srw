"""The run record's connector facts (``connector_delivery_facts``).

A start's connector facts come from the same loop as the agent's payload
(``build_datasources_payload_with_facts``), from the resolved row, its driver
and its entry, never from a copy of the entry: the payload stays byte for
byte what the goldens pin, every selected row gets a fact (with why it was
not delivered), and no fact carries a credential, URL userinfo, a lease
token or the ``cli_hint`` text. The lease step's sink adds the images a
service or registered driver ran on, attributed to the execution that
delivered them, and the binding a git swap candidate ended with.
"""

from __future__ import annotations

import copy
import json
import logging
from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID

import pytest

from agent.connectors.legacy import binding_from_legacy_entry
from orchestrator.services import agent_datasource_payload as payload_module
from orchestrator.services import connector_bind_time as bind_time
from orchestrator.services import connector_credential_leases as leases
from orchestrator.services import connector_delivery_facts as facts_module
from orchestrator.services import connector_service_images
from orchestrator.services.connector_drivers import builtin_connector_drivers
from orchestrator.services.connector_drivers.base import DatasourceDriver
from orchestrator.services.connector_secrets import (
    connector_secret_name,
    credential_refs,
    read_connector_credentials,
    secret_values,
)
from orchestrator.services.connector_service_images import BoundImage
from orchestrator.services.implied_project_knowledge import (
    NO_CONNECTOR,
    with_implied_project_knowledge,
)
from orchestrator.security.crypto import encrypt
from shared.connectors.builtin import (
    CREDENTIALS_SPEC,
    GIT_SWAP_SPEC,
    REPOSITORY_SPEC,
)
from tests._connector_goldens import (
    FIXED_TS,
    KUBECONFIG_YAML,
    SSH_PRIVATE_KEY,
    all_rows,
    resolved_row,
    wire_bytes,
)
from tests.test_connector_goldens_payload import CASES

ECHO_IMAGE = "srw-registry:5000/srw-driver-echo:tilt-1@sha256:" + "ab" * 32
ECHO_DIGEST = "sha256:" + "cd" * 32
BIND_DIGEST = "sha256:" + "ef" * 32
PARENT = "00000000-0000-4000-8000-0000000000e1"
CHILD = "00000000-0000-4000-8000-0000000000e2"
ECHO_ID = "66666666-7777-4888-8999-aaaaaaaaaaaa"
REGISTERED_ID = "77777777-7777-4888-8999-aaaaaaaaaaaa"
REGISTRATION_ID = "88888888-7777-4888-8999-aaaaaaaaaaaa"
LEASE_TOKEN = "scl_LEASETOKENVALUEnevertobeseen0000"

#: Every credential the golden rows hold, and the parts of a URL that can.
SEEDED_SECRETS = (
    "billing-secret",
    "vendor-secret",
    "kube-secret",
    "ghp_widgets-secret",
    "pg-secret",
    "orders:pg-secret",
    "neo-secret",
    "mongo-secret",
    "events:mongo-secret",
    "dav-secret",
    "mail-secret",
    "kb-secret",
    "mcp-secret",
    "stdio-secret",
    "query-secret",
    "path-secret",
    "echo-upstream-secret",
    "registered-secret",
    "Z29sZGVu",
    SSH_PRIVATE_KEY.splitlines()[1],
    KUBECONFIG_YAML,
    LEASE_TOKEN,
    # The cli_hint text is the agent's, never the record's.
    'curl -H "Authorization: Bearer $BILLING_TOKEN" $BILLING_URL',
    "clone with care",
)


def _dependencies(*, mcp: bool = True, registry: Any = None):
    return payload_module.DatasourcePayloadDependencies(
        logger=SimpleNamespace(warning=lambda *_args, **_kwargs: None),
        mcp_datasources_enabled=lambda: mcp,
        connector_drivers=registry or builtin_connector_drivers(),
        workspace_ssh_known_hosts=lambda: "",
    )


def _build(rows, **kwargs):
    return payload_module.build_datasources_payload_with_facts(
        rows, dependencies=_dependencies(**kwargs)
    )


def _only(facts, **match) -> dict:
    found = [f for f in facts if all(f.get(k) == v for k, v in match.items())]
    assert len(found) == 1, (match, facts)
    return found[0]


# =============================================================================
# The payload is the payload
# =============================================================================


@pytest.mark.parametrize("case_id", list(CASES))
def test_the_payload_is_byte_identical_and_every_row_has_a_fact(case_id):
    case = CASES[case_id]
    rows = [dict(row) for row in copy.deepcopy(case.rows)]
    payload_module.apply_cloud_storage_override(rows, dict(case.job_context))
    plain = payload_module.build_datasources_payload(
        copy.deepcopy(rows), dependencies=_dependencies(mcp=case.mcp)
    )
    payload, facts = _build(copy.deepcopy(rows), mcp=case.mcp)

    assert wire_bytes(payload) == wire_bytes(plain)
    assert [f["connector_id"] for f in facts] == [
        facts_module.canonical_connector_id(row.get("id")) for row in rows
    ]
    delivered = [f for f in facts if f["delivered"]]
    assert len(delivered) == len(payload or [])
    for fact, entry in zip(delivered, payload or []):
        # The fact is the entry's, built in the same loop.
        assert fact["name_seen"] == entry["name"]
        assert fact["type"] == entry["type"]
        assert fact["description_seen"] == entry["description"]
        assert fact["read_only"] is bool(entry["project_read_only"])
        # The agent's own rule decides the access level and the driver.
        binding = binding_from_legacy_entry(entry)
        if binding is None:
            assert fact["access"] is None
        else:
            assert (fact["access"], fact["driver"]) == (
                binding.access,
                binding.driver,
            )
    json.dumps(facts)  # plain JSON


def test_no_underscore_key_reaches_the_wire():
    """The keys the resolvers, the credential read and the cloud override
    stamp for the facts are never picked up by an entry
    (``payload_entry`` builds each from its own keys)."""
    stamps = {
        "_resource_version": 7,
        "_resource_revision": "rev-7",
        "_secret_version": 3,
        "_secret_updated_at": FIXED_TS,
        "_credential_source": "resource_secret",
        "_project_note": "A note on the link",
        "_link_read_only": False,
        "_job_read_only": True,
    }
    for read_only in (False, True, None):
        rows = all_rows(project_read_only=read_only)
        stamped = [{**row, **stamps} for row in copy.deepcopy(rows)]
        dependencies = _dependencies()
        assert wire_bytes(
            payload_module.build_datasources_payload(stamped, dependencies=dependencies)
        ) == wire_bytes(
            payload_module.build_datasources_payload(rows, dependencies=dependencies)
        )


def test_the_plain_payload_never_builds_a_fact(monkeypatch):
    monkeypatch.setattr(
        facts_module, "row_fact", MagicMock(side_effect=AssertionError("built"))
    )
    assert payload_module.build_datasources_payload(
        all_rows(), dependencies=_dependencies()
    )


def test_a_fact_that_cannot_be_built_never_fails_the_payload(monkeypatch):
    monkeypatch.setattr(
        facts_module, "_row_fact", MagicMock(side_effect=RuntimeError("bug"))
    )
    payload, facts = _build(all_rows())
    assert wire_bytes(payload) == wire_bytes(
        payload_module.build_datasources_payload(
            all_rows(), dependencies=_dependencies()
        )
    )
    assert {f["capture_error"] for f in facts} == {"RuntimeError"}
    assert [f["connector_id"] for f in facts] == [
        facts_module.canonical_connector_id(row["id"]) for row in all_rows()
    ]


def test_forwarded_datasources_keeps_its_behaviour():
    rows = all_rows() + [resolved_row("email", id=REGISTERED_ID, name="Second")]
    rows.append(resolved_row("postgresql", read_only=True, project_read_only=False))
    deps = _dependencies(mcp=False)
    decisions = payload_module.forwarding_decisions(rows, dependencies=deps)
    forwarded = payload_module.forwarded_datasources(rows, dependencies=deps)
    assert [row for row, reason in decisions if reason is None][:-1] == forwarded[:-1]
    # The creator's tag still reaches the forwarded copy, and only it.
    assert forwarded[-1]["project_read_only"] is True
    assert rows[-1]["project_read_only"] is False
    assert [reason for _row, reason in decisions if reason] == [
        facts_module.DEPLOYMENT_GATE_OFF,
        facts_module.DEPLOYMENT_GATE_OFF,
        facts_module.OVER_PER_EXECUTION_LIMIT,
    ]


# =============================================================================
# Not delivered, and why
# =============================================================================


class _NoEntryDriver(DatasourceDriver):
    def bind(self, row, credentials, *, ctx):
        return None


class _RefusingDriver(DatasourceDriver):
    def runtime_allowed(self, row, gates):
        return False


class _Registry:
    """The shipped drivers, with the credentials type served by ``driver``."""

    def __init__(self, driver: DatasourceDriver) -> None:
        self.inner = builtin_connector_drivers()
        self.driver = driver

    def for_type(self, ds_type):
        return self.driver if ds_type == "credentials" else self.inner.for_type(ds_type)

    def get(self, name):
        return self.inner.get(name)


class TestNotDelivered:
    def test_a_deployment_gate_that_is_off_is_named_and_logged(self, caplog):
        rows = [resolved_row("mcp_remote"), resolved_row("postgresql")]
        with caplog.at_level(logging.WARNING, logger=payload_module.__name__):
            payload, facts = _build(rows, mcp=False)
        fact = _only(facts, type="mcp")
        assert fact["delivered"] is False
        assert fact["not_delivered"] == facts_module.DEPLOYMENT_GATE_OFF
        assert fact["driver"] == "srw.mcp-remote/v1" and fact["access"] is None
        assert [entry["type"] for entry in payload] == ["postgresql"]
        assert rows[0]["id"] in caplog.text and "mcp_datasources" in caplog.text
        # The name, a user's text, stays out of the line.
        assert "Docs MCP" not in caplog.text

    @pytest.mark.parametrize(
        "credentials",
        [
            {"transport": "stdio", "command": "npx"},
            json.dumps({"transport": "stdio", "command": "npx"}),
        ],
    )
    def test_a_stored_stdio_server_is_retired(self, credentials):
        _payload, facts = _build([resolved_row("mcp_stdio", credentials=credentials)])
        (fact,) = facts
        assert fact["not_delivered"] == facts_module.STDIO_RETIRED
        assert fact["driver"] == "srw.mcp/v1"

    def test_a_second_mailbox_is_over_the_limit(self):
        rows = [
            resolved_row("email"),
            resolved_row("email", id=REGISTERED_ID, name="Sales inbox"),
        ]
        payload, facts = _build(rows)
        assert len(payload) == 1
        assert [f["not_delivered"] for f in facts] == [
            None,
            facts_module.OVER_PER_EXECUTION_LIMIT,
        ]

    @pytest.mark.parametrize(
        ("ds_type", "reason"),
        [
            ("cloud_folder", facts_module.DELIVERED_BY_MOUNT),
            ("cloud_outbox", facts_module.DELIVERED_BY_MOUNT),
            ("cloud_folder_checkout", facts_module.DELIVERED_AS_CHECKOUT),
        ],
    )
    def test_a_folder_is_delivered_by_mount_or_as_a_checkout(self, ds_type, reason):
        row = resolved_row("generic", type=ds_type, connection_url=None, cli_hint=None)
        payload, facts = _build([row])
        assert payload is None
        (fact,) = facts
        assert (fact["delivered"], fact["not_delivered"]) == (False, reason)
        assert fact["plane"] in ("in_pod", "bind_time")

    def test_a_bind_that_returns_nothing_is_no_entry(self):
        registry = _Registry(_NoEntryDriver(CREDENTIALS_SPEC))
        payload, facts = _build([resolved_row("credentials")], registry=registry)
        assert payload is None
        assert facts[0]["not_delivered"] == facts_module.NO_ENTRY

    def test_a_drivers_own_refusal_is_named_as_such(self):
        registry = _Registry(_RefusingDriver(CREDENTIALS_SPEC))
        _payload, facts = _build([resolved_row("credentials")], registry=registry)
        assert facts[0]["not_delivered"] == facts_module.RUNTIME_NOT_ALLOWED

    def test_a_stored_type_no_driver_serves_is_delivered_as_stored(self):
        row = resolved_row("generic", type="ftp", project_read_only=True)
        payload, facts = _build([row])
        assert len(payload) == 1
        (fact,) = facts
        assert fact["delivered"] is True and fact["driver"] is None
        assert fact["access"] is None and fact["read_only"] is True


# =============================================================================
# Read-only, access and the description the agent saw
# =============================================================================


class TestAccess:
    @pytest.mark.parametrize(
        ("link", "tag", "override", "parts", "read_only"),
        [
            (False, None, None, {"link": False, "creator": False, "job": False}, False),
            (None, None, None, {"link": None, "creator": False, "job": False}, False),
            (True, None, None, {"link": True, "creator": False, "job": False}, True),
            (False, True, None, {"link": False, "creator": True, "job": False}, True),
            (False, None, True, {"link": False, "creator": False, "job": True}, True),
            (True, None, False, {"link": True, "creator": False, "job": False}, True),
        ],
    )
    def test_the_read_only_parts(self, link, tag, override, parts, read_only):
        rows = [resolved_row("webdav", project_read_only=link, read_only=tag)]
        context = {} if override is None else {"cloud_storage_read_only": override}
        payload_module.apply_cloud_storage_override(rows, context)
        payload, (fact,) = _build(rows)
        assert fact["read_only_parts"] == parts
        assert fact["read_only"] is read_only is bool(payload[0]["project_read_only"])
        assert fact["access"] == ("ReadOnly" if read_only else "ReadWrite")

    def test_a_public_connector_without_a_mode_is_the_creators_read_only(self):
        _payload, (fact,) = _build([resolved_row("postgresql", is_global=True)])
        assert fact["read_only_parts"]["creator"] is True and fact["read_only"]

    @pytest.mark.parametrize(
        ("link", "access"), [(False, "send"), (True, "read")], ids=["rw", "ro"]
    )
    def test_email_is_its_tier(self, link, access):
        row = resolved_row(
            "email", project_read_only=link, config={"access": "send", "folders": []}
        )
        _payload, (fact,) = _build([row])
        assert fact["access"] == access

    def test_a_dropped_row_still_says_how_it_would_have_bound(self):
        row = resolved_row("mcp_remote", read_only=True, project_read_only=False)
        _payload, (fact,) = _build([row], mcp=False)
        assert fact["read_only"] is True and fact["access"] is None


class TestDescription:
    @pytest.mark.parametrize(
        ("over", "seen", "source"),
        [
            # The project's note on the link wins (the resolvers' rule).
            (
                {"description": "Use the replica", "_project_note": "Use the replica"},
                "Use the replica",
                facts_module.PROJECT_NOTE,
            ),
            ({"_project_note": None}, "Order history", facts_module.CONNECTOR),
            ({"_project_note": "   "}, "Order history", facts_module.CONNECTOR),
            ({"description": None, "_project_note": None}, None, facts_module.NONE),
            # SRW's own row: its description is held back, nothing seen.
            ({"description": None, "_project_note": ""}, None, facts_module.NONE),
            # A row read without the note cannot tell the two apart.
            ({}, "Order history", None),
        ],
    )
    def test_where_the_description_came_from(self, over, seen, source):
        _payload, (fact,) = _build([resolved_row("postgresql", **over)])
        assert (fact["description_seen"], fact["description_source"]) == (seen, source)

    def test_a_dropped_row_saw_no_description(self):
        row = resolved_row("mcp_remote", _project_note=None)
        _payload, (fact,) = _build([row], mcp=False)
        assert fact["description_seen"] is None
        assert fact["description_source"] is None


class TestEndpointAndConfig:
    def test_only_scheme_host_and_port_and_the_resources_config(self):
        row = resolved_row(
            "repository_token",
            connection_url=(
                "https://user:path-secret@git.example.test:8443/acme/w.git"
                "?token=query-secret#frag"
            ),
            cli_hint="clone with care",
        )
        _payload, (fact,) = _build([row])
        assert fact["endpoint"] == "https://git.example.test:8443"
        assert fact["config"] == {
            "forge": "github",
            "endpoint": "https://git.example.test:8443",
            "default_branch": "main",
            "auth_method": "token",
        }
        assert fact["default_branch"] == "main"
        assert fact["cli_hint_present"] is True

    def test_a_remote_mcp_server_names_its_headers_never_their_values(self):
        row = resolved_row(
            "mcp_remote",
            credentials={
                "transport": "http",
                "auth": {"type": "headers", "headers": {"X-Api-Key": "mcp-secret"}},
            },
        )
        _payload, (fact,) = _build([row])
        assert fact["config"]["header_names"] == ["X-Api-Key"]
        assert "mcp-secret" not in json.dumps(fact)


# =============================================================================
# The credential read: resource and secret versions
# =============================================================================


def _neo4j_row(**over):
    row = resolved_row(
        "neo4j",
        connection_url="bolt://graph.example.test:7687",
        credentials={"username": "graph", "password": "neo-secret"},
    )
    row.update(over)
    return row


def _record(row, *, linked_updated_at=FIXED_TS, refs=None):
    driver = builtin_connector_drivers().for_type(row["type"])
    values = secret_values(driver, row)
    name = connector_secret_name(row["id"])
    return {
        "id": UUID(row["id"]),
        "scope_kind": "Account",
        "scope_name": "00000000-0000-0000-0000-0000000000c1",
        "linked_updated_at": linked_updated_at,
        "refs": json.dumps(credential_refs(name, values) if refs is None else refs),
        "resource_version": 7,
        "revision": "sha256:rev7",
        "ciphertext": encrypt(json.dumps(values)),
        "keys": sorted(values),
        "secret_version": 3,
        "secret_updated_at": datetime(2026, 2, 3, tzinfo=timezone.utc),
    }


def _store(*records):
    return SimpleNamespace(
        store=SimpleNamespace(fetch=AsyncMock(return_value=list(records)))
    )


_STAMPS = (
    "_credential_source",
    "_resource_version",
    "_resource_revision",
    "_secret_version",
    "_secret_updated_at",
)


class TestVersions:
    @pytest.mark.asyncio
    async def test_a_secret_read_names_its_resource_and_secret_versions(self):
        row = _neo4j_row()
        dependencies = _store(_record(row))
        await read_connector_credentials(
            [row], authorized=[row["id"]], dependencies=dependencies
        )
        assert {key: row[key] for key in _STAMPS} == {
            "_credential_source": "resource_secret",
            "_resource_version": 7,
            "_resource_revision": "sha256:rev7",
            "_secret_version": 3,
            "_secret_updated_at": datetime(2026, 2, 3, tzinfo=timezone.utc),
        }
        query = dependencies.store.fetch.await_args.args[0]
        assert "r.resource_version" in query and "s.version" in query
        # Nothing else of the secret becomes a stamp.
        assert not {key for key in row if key.startswith("_")} - set(_STAMPS)
        _payload, (fact,) = _build([row])
        assert (
            fact["credential_source"],
            fact["resource_version"],
            fact["resource_revision"],
            fact["secret_version"],
            fact["secret_updated_at"],
        ) == ("resource_secret", 7, "sha256:rev7", 3, "2026-02-03T00:00:00+00:00")

    @pytest.mark.asyncio
    async def test_a_resource_out_of_step_names_no_version(self):
        row = _neo4j_row()
        record = _record(
            row, linked_updated_at=datetime(2025, 1, 1, tzinfo=timezone.utc)
        )
        await read_connector_credentials(
            [row], authorized=[row["id"]], dependencies=_store(record)
        )
        assert row["_credential_source"] == "row"
        assert not {"_resource_version", "_secret_version"} & set(row)
        assert row["credentials"]["password"] == "neo-secret"

    @pytest.mark.asyncio
    async def test_a_resource_in_step_without_its_secret_names_the_resource_only(self):
        # Written before the secrets existed: the resource is this row's, the
        # credentials still the row's own.
        row = _neo4j_row()
        await read_connector_credentials(
            [row],
            authorized=[row["id"]],
            dependencies=_store(_record(row, refs="not-a-dict")),
        )
        assert row["_credential_source"] == "row"
        assert row["_resource_version"] == 7
        assert "_secret_version" not in row

    @pytest.mark.asyncio
    async def test_a_row_without_a_resource_delivers_its_own(self):
        row = _neo4j_row()
        await read_connector_credentials(
            [row], authorized=[row["id"]], dependencies=_store()
        )
        assert row["_credential_source"] == "row"
        _payload, (fact,) = _build([row])
        assert fact["credential_source"] == "row" and fact["resource_version"] is None


# =============================================================================
# The lease step's sink
# =============================================================================


def _echo_row() -> dict:
    return resolved_row(
        "generic",
        id=ECHO_ID,
        name="Echo",
        type="echo_service",
        connection_url=None,
        cli_hint=None,
        credentials={"secret": "echo-upstream-secret"},
        config={"host": "echo.example.test", "port": 443},
    )


@pytest.fixture
def service(monkeypatch):
    seen: dict[str, Any] = {"image_reads": 0}

    async def bind(conn, *, spec, connector_id, owner):
        seen["bind_owner"] = owner
        return ECHO_DIGEST

    async def issue(
        _conn, *, owner, connector_id, driver, access, image_digest, ttl_seconds
    ):
        return SimpleNamespace(
            id="lease-1", connector_id=connector_id, token=LEASE_TOKEN, issued=False
        )

    async def image_for_digest(conn, *, driver, digest):
        seen["image_reads"] += 1
        return BoundImage(
            driver=driver,
            reference=ECHO_IMAGE,
            digest=digest,
            resolved_at=FIXED_TS,
            spec=None,
            spec_hash="sha256:spec",
            protocol_version="1.0",
        )

    monkeypatch.setattr(connector_service_images, "bind_service_image", bind)
    monkeypatch.setattr(connector_service_images, "image_for_digest", image_for_digest)
    monkeypatch.setattr(leases, "issue_or_redeliver", issue)
    return seen


def _echo_build():
    registry = builtin_connector_drivers(echo_service_image=ECHO_IMAGE)
    return _build([_echo_row()], registry=registry)


class TestServiceImages:
    @pytest.mark.asyncio
    async def test_the_digest_is_the_delivering_executions_not_the_lease_owners(
        self, service
    ):
        payload, facts = _echo_build()
        owner = leases.LeaseOwner("job", PARENT, borrowed_by=CHILD)
        sink: dict[str, dict] = {}
        await leases.deliver_connector_leases(
            object(), payload, owner=owner, facts=sink
        )
        assert payload[0]["credentials"]["lease"]["token"] == LEASE_TOKEN
        record = sink[ECHO_ID]
        assert record["execution"] == {"kind": "job", "id": CHILD}
        assert record["lease_owner"] == {"kind": "job", "id": PARENT}
        assert record["images"] == [
            {
                "role": "service_driver",
                "driver": "srw.echo-service/v1",
                "registration_id": None,
                "image_reference": ECHO_IMAGE,
                "image_digest": ECHO_DIGEST,
                "spec_hash": "sha256:spec",
                "protocol_version": "1.0",
                "image_stale": False,
                "bound_at": None,
                "source": "pinned",
            }
        ]
        (fact,) = facts_module.finish_connector_facts(
            facts, payload=payload, delivery=sink
        )
        assert fact["images"] == record["images"]
        assert fact["lease_owner"] == {"kind": "job", "id": PARENT}
        assert fact["plane"] == "service" and fact["delivered"] is True

    @pytest.mark.asyncio
    async def test_its_own_lease_names_no_other_owner(self, service):
        payload, facts = _echo_build()
        sink: dict[str, dict] = {}
        await leases.deliver_connector_leases(
            object(), payload, owner=leases.LeaseOwner.thread(PARENT), facts=sink
        )
        assert sink[ECHO_ID]["execution"] == {"kind": "thread", "id": PARENT}
        (fact,) = facts_module.finish_connector_facts(
            facts, payload=payload, delivery=sink
        )
        assert fact["lease_owner"] is None and len(fact["images"]) == 1

    @pytest.mark.asyncio
    async def test_an_unreadable_image_record_never_fails_the_delivery(
        self, service, monkeypatch
    ):
        async def broken(conn, *, driver, digest):
            raise RuntimeError("down")

        monkeypatch.setattr(connector_service_images, "image_for_digest", broken)
        payload, _facts = _echo_build()
        sink: dict[str, dict] = {}
        assert (
            await leases.deliver_connector_leases(
                object(), payload, owner=leases.LeaseOwner.thread(PARENT), facts=sink
            )
            == 1
        )
        (image,) = sink[ECHO_ID]["images"]
        assert image["image_digest"] == ECHO_DIGEST and image["image_reference"] is None

    @pytest.mark.asyncio
    async def test_without_a_sink_nothing_more_is_read(self, service):
        payload, _facts = _echo_build()
        assert (
            await leases.deliver_connector_leases(
                object(), payload, owner=leases.LeaseOwner.thread(PARENT)
            )
            == 1
        )
        assert service["image_reads"] == 0


def _registered_entry() -> dict:
    return {
        "type": "image_driver",
        "name": "Acme",
        "description": None,
        "connection_url": None,
        "credentials": {},
        "project_read_only": False,
        "datasource_id": REGISTERED_ID,
    }


def _bound_row(**over) -> dict:
    row = {
        "id": "99999999-0000-4000-8000-000000000001",
        "status": "bound",
        "attempt": 1,
        "read_only": False,
        "image_reference": "registry.example.test/acme/driver:1",
        "image_digest": BIND_DIGEST,
        "delivery_ciphertext": encrypt(
            json.dumps({"env_vars": {"ACME_TOKEN": "registered-secret"}})
        ),
        "error_class": None,
        "error_message": None,
        "error_source": None,
        "retry_at": None,
        "created_at": FIXED_TS,
        "driver": "acme.driver/v1",
        "registration_id": REGISTRATION_ID,
        "spec_hash": "sha256:acme-spec",
        "protocol_version": "1.0",
        "image_stale": True,
        "bound_at": FIXED_TS,
    }
    row.update(over)
    return row


class TestBindTimeImages:
    @pytest.mark.asyncio
    async def test_a_delivered_binding_is_the_delivering_executions(self, monkeypatch):
        owners = []

        async def latest(conn, owner, connector_id):
            owners.append(owner)
            return _bound_row()

        monkeypatch.setattr(bind_time, "_latest", latest)
        entries = [_registered_entry()]
        owner = leases.LeaseOwner("job", PARENT, borrowed_by=CHILD)
        sink: dict[str, dict] = {}
        assert (
            await leases.deliver_connector_leases(
                object(), entries, owner=owner, facts=sink
            )
            == 1
        )
        # The binding is the lease owner's; the record the child's.
        assert owners == [owner]
        record = sink[REGISTERED_ID]
        assert record["execution"] == {"kind": "job", "id": CHILD}
        assert record["driver"] == "acme.driver/v1"
        assert record["images"] == [
            {
                "role": "bind_time_driver",
                "driver": "acme.driver/v1",
                "registration_id": REGISTRATION_ID,
                "image_reference": "registry.example.test/acme/driver:1",
                "image_digest": BIND_DIGEST,
                "spec_hash": "sha256:acme-spec",
                "protocol_version": "1.0",
                "image_stale": True,
                "bound_at": FIXED_TS.isoformat(),
                "source": "pinned",
            }
        ]
        assert entries[0]["credentials"] == {
            "env_vars": {"ACME_TOKEN": "registered-secret"}
        }
        assert "registered-secret" not in json.dumps(sink)

    @pytest.mark.asyncio
    async def test_a_sessions_skipped_binding_leaves_its_notice(self, monkeypatch):
        async def latest(conn, owner, connector_id):
            return None

        monkeypatch.setattr(bind_time, "_latest", latest)
        monkeypatch.setattr(bind_time, "bind_time_runtime", lambda: None)
        entries = [_registered_entry()]
        sink: dict[str, dict] = {}
        await bind_time.deliver_bind_time_entries(
            object(), entries, owner=leases.LeaseOwner.thread(PARENT), facts=sink
        )
        assert sink[REGISTERED_ID]["notice"] == entries[0]["cli_hint"]
        assert sink[REGISTERED_ID]["notice"].startswith("Not delivered: ")
        assert sink[REGISTERED_ID]["images"] == []


class TestGitSwap:
    def _entry(self, block) -> dict:
        return {
            "type": "repository",
            "name": "Widgets",
            "description": None,
            "connection_url": "https://github.com/acme/widgets.git",
            "credentials": {},
            "project_read_only": False,
            "datasource_id": ECHO_ID.upper(),
            "config": {"forge": "github"},
            "git_swap": block,
        }

    @pytest.mark.parametrize(
        ("block", "driver", "notice"),
        [
            (
                {"url": "https://swap", "ca": "pem", "wait_seconds": 1},
                GIT_SWAP_SPEC,
                None,
            ),
            ({"fallback": "the driver is down"}, REPOSITORY_SPEC, "the driver is down"),
            (
                {"unavailable": "refused; no token"},
                REPOSITORY_SPEC,
                "refused; no token",
            ),
        ],
        ids=["served", "fallback", "unavailable"],
    )
    def test_the_lease_step_decides_the_binding(self, block, driver, notice):
        entry = self._entry(block)
        sink: dict[str, dict] = {}
        facts_module.record_binding(sink, entry, leases.LeaseOwner.thread(PARENT))
        built = facts_module.row_fact(
            resolved_row("repository_token", id=ECHO_ID),
            entry=self._entry({}),
            reason=None,
            driver=builtin_connector_drivers().for_type("repository"),
        )
        assert built["driver"] == GIT_SWAP_SPEC.name  # a candidate, at bind
        (fact,) = facts_module.finish_connector_facts([built], delivery=sink)
        assert fact["driver"] == driver.name and fact["plane"] == driver.plane
        assert fact["notice"] == notice
        assert fact["access"] == binding_from_legacy_entry(entry).access


# =============================================================================
# The implied knowledge base, and no secret anywhere
# =============================================================================


@pytest.mark.asyncio
async def test_an_implied_knowledge_base_gets_its_fact():
    project = "00000000-0000-0000-0000-0000000000b1"
    store = SimpleNamespace(get_datasource_by_managed_key=AsyncMock(return_value=None))
    payload, facts = _build([resolved_row("postgresql")])
    payload = await with_implied_project_knowledge(
        payload, store=store, project_ids=[project], created_at=FIXED_TS
    )
    finished = facts_module.finish_connector_facts(facts, payload=payload)
    assert len(finished) == 2
    fact = finished[1]
    assert fact["implied"] == NO_CONNECTOR
    assert (fact["type"], fact["driver"], fact["delivered"]) == (
        "kb",
        "srw.kb/v1",
        True,
    )
    assert fact["connector_id"] is None and fact["read_only"] is True
    assert fact["config"] == {"root_path": "knowledge"}
    assert fact["access"] == binding_from_legacy_entry(payload[1]).access
    # The inputs stay as they were.
    assert len(facts) == 1


@pytest.mark.asyncio
async def test_no_fact_carries_a_credential_userinfo_a_lease_token_or_a_cli_hint(
    service, monkeypatch
):
    async def latest(conn, owner, connector_id):
        return _bound_row()

    monkeypatch.setattr(bind_time, "_latest", latest)
    rows = all_rows() + [
        resolved_row(
            "postgresql",
            id="d5000099-0000-0000-0000-000000000099",
            connection_url=(
                "postgresql://orders:pg-secret@db.example.test:5432/orders"
                "?sslpassword=query-secret&token=query-secret"
            ),
        ),
        resolved_row(
            "repository_token",
            id="d5000098-0000-0000-0000-000000000098",
            connection_url="https://x:path-secret@git.example.test/a/b.git",
            cli_hint="clone with care",
        ),
        _echo_row(),
        resolved_row(
            "generic",
            id=REGISTERED_ID,
            name="Acme",
            type="image_driver",
            connection_url=None,
            cli_hint=None,
            credentials={"api_key": "registered-secret"},
        ),
    ]
    for row in rows:
        row.update(
            _credential_source="resource_secret",
            _resource_version=2,
            _resource_revision="sha256:r",
            _secret_version=1,
            _secret_updated_at=FIXED_TS,
            _project_note=None,
        )
    registry = builtin_connector_drivers(echo_service_image=ECHO_IMAGE)
    payload, facts = _build(rows, registry=registry)
    sink: dict[str, dict] = {}
    await leases.deliver_connector_leases(
        object(),
        payload,
        owner=leases.LeaseOwner("job", PARENT, borrowed_by=CHILD),
        facts=sink,
    )
    finished = facts_module.finish_connector_facts(
        facts, payload=payload, delivery=sink
    )
    assert len(finished) == len(rows) and {f["type"] for f in finished} >= set(
        row["type"] for row in rows
    )
    # The wire carries them, so the check can fail.
    wire = json.dumps(payload)
    for carried in (LEASE_TOKEN, "pg-secret", "billing-secret", "registered-secret"):
        assert carried in wire, carried
    assert [image["role"] for image in sink[ECHO_ID]["images"]] == ["service_driver"]
    assert [image["role"] for image in sink[REGISTERED_ID]["images"]] == [
        "bind_time_driver"
    ]
    text = json.dumps(finished) + json.dumps(sink)
    for secret in SEEDED_SECRETS:
        assert secret not in text, secret
    assert "@" not in "".join(f["endpoint"] or "" for f in finished)
