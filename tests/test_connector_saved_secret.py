"""A saved connector credential is not carried over to another host.

One rule for Save and Test, whatever the driver: another scheme, host or
port needs the credential again, another path does not. Driven through the
real router with every built-in driver.
"""

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from orchestrator.services.connector_drivers import builtin_connector_drivers
from orchestrator.services.connector_drivers.registered import RegisteredImageDriver
from orchestrator.services.connector_drivers.saved_secret import (
    address_origin,
    carried_secret,
)
from shared.connectors.builtin import GITEA_MCP_SPEC, IMAGE_DRIVER_SPEC
from tests.test_datasources_router_wire import DATASOURCE_ID, USER_ID, _store, _wire

BEARER = {"transport": "http", "auth": {"type": "bearer", "token": "s3cret"}}
LOGIN = {"username": "neo", "password": "s3cret"}


def _row(type_, url=None, credentials=None, config=None):
    return {
        "id": DATASOURCE_ID,
        "name": "conn",
        "type": type_,
        "created_by": USER_ID,
        "connection_url": url,
        "credentials": credentials or {},
        "config": config or {},
    }


def _put(row, body, *, drivers=None):
    store = _store(get_datasource=AsyncMock(return_value=row))
    wire = _wire(store=store, datasource=row, mcp_enabled=True)
    if drivers is not None:
        object.__setattr__(wire.ops, "connector_drivers", drivers)
    response = wire.client.put(f"/api/datasources/{DATASOURCE_ID}", json=body)
    return response, store.update_datasource


#: type, saved URL, saved credentials, the field to enter again, and the
#: credentials entered again.
SENT = [
    (
        "mcp",
        "https://mcp.example.test/mcp",
        BEARER,
        "/credentials/auth/token",
        {"transport": "http", "auth": {"type": "bearer", "token": "again"}},
    ),
    (
        "mcp",
        "https://mcp.example.test/mcp",
        {"transport": "http", "auth": {"type": "headers", "headers": {"X-K": "s"}}},
        "/credentials/auth/headers/X-K",
        {"transport": "http", "auth": {"type": "headers", "headers": {"X-K": "a"}}},
    ),
    (
        "repository",
        "https://github.com/acme/widgets.git",
        {"auth_method": "token", "token": "s3cret"},
        "/credentials/token",
        {"auth_method": "token", "token": "again"},
    ),
    (
        "kb",
        "https://github.com/acme/notes.git",
        {"auth_method": "token", "token": "s3cret"},
        "/credentials/token",
        {"auth_method": "token", "token": "again"},
    ),
    (
        "webdav",
        "https://dav.example.test/files",
        LOGIN,
        "/credentials/username",
        {"username": "neo", "password": "again"},
    ),
    (
        "neo4j",
        "bolt://graph.example.test:7687/db",
        LOGIN,
        "/credentials/username",
        {"username": "neo", "password": "again"},
    ),
    (
        "generic",
        "https://api.example.test/v1",
        {"env_vars": {"API_KEY": "s3cret"}},
        "/credentials/env_vars/API_KEY",
        {"env_vars": {"API_KEY": "again"}},
    ),
]


def _with_host(url, host):
    scheme, rest = url.split("://", 1)
    return f"{scheme}://{host}/{rest.split('/', 1)[1]}"


@pytest.mark.parametrize(
    ("type_", "url", "credentials", "field", "again"),
    SENT,
    ids=[f"{case[0]}-{case[3].rsplit('/', 1)[1]}" for case in SENT],
)
class TestSave:
    def _other(self, type_, url):
        # The knowledge-base driver only takes hosts it trusts.
        return _with_host(url, "gitlab.com" if type_ == "kb" else "other.example.org")

    def test_another_host_needs_the_secret_again(
        self, type_, url, credentials, field, again
    ):
        row = _row(type_, url, credentials, {"forge": "gitea"} if "git" in url else {})
        other = self._other(type_, url)
        response, write = _put(row, {"connection_url": other})
        assert response.status_code == 400
        detail = response.json()["detail"]
        assert detail["code"] == "connector_secret_required"
        assert detail["field"] == field
        assert "Enter the credential again" in detail["message"]
        assert "s3cret" not in response.text
        write.assert_not_awaited()

        response, write = _put(row, {"connection_url": other, "credentials": again})
        assert response.status_code == 200
        assert write.await_args.kwargs["credentials"] == again

    def test_another_path_on_the_host_keeps_it(
        self, type_, url, credentials, field, again
    ):
        response, write = _put(
            _row(type_, url, credentials), {"connection_url": url + "/more"}
        )
        assert response.status_code == 200
        assert write.await_args.kwargs["credentials"] is None

    @pytest.mark.parametrize("change", ["port", "scheme"])
    def test_another_port_or_scheme_is_another_host(
        self, type_, url, credentials, field, again, change
    ):
        scheme, rest = url.split("://", 1)
        host, path = rest.split("/", 1)
        other = (
            f"{scheme}://{host.split(':')[0]}:8443/{path}"
            if change == "port"
            else f"{'http' if scheme == 'https' else 'neo4j'}://{host}/{path}"
        )
        response, write = _put(_row(type_, url, credentials), {"connection_url": other})
        assert response.status_code == 400
        write.assert_not_awaited()


def test_an_address_cannot_be_cleared_and_set_again_to_keep_the_secret():
    row = _row("webdav", "https://dav.example.test/", LOGIN)
    cleared, _ = _put(row, {"connection_url": ""})
    assert cleared.status_code == 200
    response, write = _put(
        {**row, "connection_url": ""}, {"connection_url": "https://other.example.org/"}
    )
    assert response.status_code == 400
    write.assert_not_awaited()


def test_a_merge_does_not_carry_the_variables_it_leaves_out():
    row = _row(
        "credentials",
        "https://api.example.test",
        {"env_vars": {"USERNAME": "u", "PASSWORD": "s3cret"}},
    )
    body = {
        "connection_url": "https://other.example.org",
        "credentials": {"env_vars": {"USERNAME": "u"}},
    }
    response, write = _put(row, body)
    assert response.status_code == 400
    assert response.json()["detail"]["field"] == "/credentials/env_vars/PASSWORD"
    write.assert_not_awaited()
    body["credentials"]["env_vars"]["PASSWORD"] = "again"
    assert _put(row, body)[0].status_code == 200


@pytest.mark.parametrize(
    ("row", "body"),
    [
        # No credential saved.
        (
            _row(
                "mcp",
                "https://mcp.example.test/mcp",
                {"transport": "http", "auth": {"type": "none"}},
            ),
            {"connection_url": "https://other.example.org/mcp"},
        ),
        # The login is part of the URL, which the edit replaces whole.
        (
            _row("postgresql", "postgresql://u:s3cret@db.example.test/app"),
            {"connection_url": "postgresql://u:again@other.example.org/app"},
        ),
        # The same host, written another way.
        (
            _row("webdav", "https://dav.example.test/a", LOGIN),
            {"connection_url": "https://DAV.example.test:443/b"},
        ),
        # Nothing about the address changes.
        (_row("webdav", "https://dav.example.test/a", LOGIN), {"name": "renamed"}),
    ],
    ids=["no-secret", "login-in-url", "same-host", "rename"],
)
def test_what_needs_no_secret_again(row, body):
    response, write = _put(row, body)
    assert response.status_code == 200, response.text
    write.assert_awaited_once()


def test_an_ssh_key_stays_because_no_host_receives_it():
    from orchestrator.services.connector_drivers.repository import RepositoryDriver

    stored = _row(
        "repository",
        "ssh://git@git.example.test/acme/widgets.git",
        {"auth_method": "ssh", "ssh_key": "KEY"},
        {"forge": "gitea"},
    )
    moved = {**stored, "connection_url": "ssh://git@other.example.org/acme/w.git"}
    assert carried_secret(RepositoryDriver(), stored, moved, None) is None


def test_a_managed_mcp_server_takes_its_address_from_the_config():
    drivers = builtin_connector_drivers(
        managed_mcp_images={GITEA_MCP_SPEC.name: "registry/gitea-mcp:1"}
    )
    driver = drivers.get(GITEA_MCP_SPEC.name)
    config = driver.derived_config({"url": "https://git.example.test"})
    row = _row(GITEA_MCP_SPEC.legacy_type, None, {"token": "s3cret"}, config)
    other = {"config": {"url": "https://other.example.org"}}
    response, write = _put(row, other, drivers=drivers)
    assert response.status_code == 400
    assert response.json()["detail"]["field"] == "/credentials/token"
    write.assert_not_awaited()
    same, _ = _put(
        row, {"config": {"url": "https://git.example.test"}}, drivers=drivers
    )
    assert same.status_code == 200
    again, _ = _put(row, {**other, "credentials": {"token": "again"}}, drivers=drivers)
    assert again.status_code == 200


def test_a_registered_driver_names_its_host_through_its_egress():
    from dataclasses import replace

    from shared.connectors.contract import EgressRule

    spec = replace(
        IMAGE_DRIVER_SPEC, egress=(EgressRule("${config.server}", ("${config.port}",)),)
    )
    driver = RegisteredImageDriver(
        SimpleNamespace(spec=spec, image_reference="ghcr.io/acme/env:1")
    )
    stored = _row(
        "image_driver",
        None,
        {"tls": {"client_key": "s3cret"}},
        {"server": "a.example.test", "port": 443, "level": 1},
    )

    def carried(config, entered=None):
        effective = {**stored, "config": config}
        if entered is not None:
            effective["credentials"] = entered
        return carried_secret(driver, stored, effective, entered)

    assert carried({**stored["config"], "level": 2}) is None
    moved = {**stored["config"], "server": "b.example.test"}
    assert carried(moved) == "/credentials/tls"
    assert carried(moved, {"tls": {"client_key": "again"}}) is None


@pytest.mark.parametrize(
    ("one", "other", "same"),
    [
        ("https://a.test/x", "https://A.test:443/y?z=1", True),
        ("https://a.test", "https://a.test.", True),
        ("https://a.test", "http://a.test", False),
        ("https://a.test", "https://a.test:8443", False),
        ("https://a.test/x", "https://a.test@b.test/x", False),
        # Parsers disagree about where this host ends.
        ("https://a.test/x", "https://a.test\\@b.test/x", False),
        ("https://b.test/x", "https://a.test\\@b.test/x", False),
        ("jdbc:postgresql://a.test/x", "jdbc:postgresql://a.test/y", True),
        ("mongodb://a.test:1,b.test:2/x", "mongodb://a.test:1,c.test:2/x", False),
        ("host=a.test dbname=x", "host=b.test dbname=x", False),
    ],
)
def test_the_origin_of_an_address(one, other, same):
    assert (address_origin(one) == address_origin(other)) is same
