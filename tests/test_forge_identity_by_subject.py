"""Forge access is bound to the person, not to an email address.

personal_memory §4.8 (WP0), rules 3 and 4:

* A grant finds the forge account by the user's Keycloak subject. An account
  found by address is used only when it is nobody else's: one linked to
  another current SRW user's subject, the service account and a forge admin
  are refused, so an address a colleague added to their own account never
  receives this user's vault. A stale subject (nobody holds it any more) is
  healed by re-linking, as before.
* A knowledge-base connector or an external-vault attach whose URL names a
  repository SRW manages on its own forge is refused.

The forge is a fake over ``httpx.MockTransport`` that answers the admin user
list with its ``login_name`` filter as Gitea 1.22 does.
"""

from __future__ import annotations

import json
from typing import Any
from urllib.parse import parse_qs, unquote, urlsplit

import httpx
import pytest
from fastapi import HTTPException

from orchestrator.services import gitea as gitea_mod
from orchestrator.services.datasource_config import (
    MANAGED_REPOSITORY_CONNECTOR_REFUSED,
    validate_kb_repository_url,
)

VAULT = "project-0a1b2c3d-knowledge"


class FakeForge:
    """Accounts, the Keycloak source (id 1), collaborators, and a request log."""

    def __init__(self, accounts: list[dict[str, Any]]):
        self.accounts = [
            {"source_id": 1, "is_admin": False, "login_name": "", **a} for a in accounts
        ]
        self.collaborators: dict[str, set[str]] = {}
        self.relinks: list[tuple[str, dict]] = []
        self.created: list[dict] = []
        self.removed: list[tuple[str, str]] = []

    def handler(self, request: httpx.Request) -> httpx.Response:
        path = unquote(urlsplit(str(request.url)).path)
        query = parse_qs(urlsplit(str(request.url)).query)
        if request.method == "GET" and path == "/api/v1/admin/auths":
            return httpx.Response(200, json=[{"name": "Keycloak", "id": 1}])
        if request.method == "GET" and path == "/api/v1/admin/users":
            rows = self.accounts
            if "login_name" in query:
                rows = [a for a in rows if a["login_name"] == query["login_name"][0]]
            page = int(query.get("page", ["1"])[0])
            limit = int(query.get("limit", ["50"])[0])
            return httpx.Response(200, json=rows[(page - 1) * limit : page * limit])
        if request.method == "PATCH" and path.startswith("/api/v1/admin/users/"):
            login = path.rsplit("/", 1)[1]
            patch = json.loads(request.content)
            self.relinks.append((login, patch))
            for account in self.accounts:
                if account["login"] == login:
                    account.update(patch)
            return httpx.Response(200, json={})
        if request.method == "POST" and path == "/api/v1/admin/users":
            body = json.loads(request.content)
            if any(a["email"].lower() == body["email"].lower() for a in self.accounts):
                return httpx.Response(422, json={"message": "e-mail already in use"})
            self.created.append(body)
            self.accounts.append(
                {
                    "login": body["username"],
                    "email": body["email"],
                    "login_name": body["login_name"],
                    "source_id": body["source_id"],
                    "is_admin": False,
                }
            )
            return httpx.Response(201, json={})
        if "/collaborators/" in path:
            repo = path.split("/")[5]
            user = path.rsplit("/", 1)[1]
            if request.method == "PUT":
                self.collaborators.setdefault(repo, set()).add(user)
                return httpx.Response(204)
            if request.method == "DELETE":
                self.removed.append((repo, user))
                self.collaborators.get(repo, set()).discard(user)
                return httpx.Response(204)
        return httpx.Response(
            404, json={"message": f"unhandled {request.method} {path}"}
        )


def _client(
    forge: FakeForge, directory: dict[str, dict] | None
) -> gitea_mod.GiteaClient:
    """A client whose subject directory is ``directory`` (None: unbound)."""

    async def lookup(sub: str):
        return (directory or {}).get(sub)

    client = gitea_mod.GiteaClient(
        subject_directory=lookup if directory is not None else None
    )
    client._url = "http://gitea"
    client._user = "srw"
    client._initialized = True
    client._client = httpx.AsyncClient(transport=httpx.MockTransport(forge.handler))
    return client


ANN = {"email": "ann@example.test", "keycloak_sub": "sub-ann"}
BOB = {"email": "bob@example.test", "keycloak_sub": "sub-bob"}
DIRECTORY = {"sub-ann": ANN, "sub-bob": BOB}


class TestGrantResolvesBySubject:
    @pytest.mark.asyncio
    async def test_an_address_on_a_colleagues_account_receives_nothing(self):
        # Bob added ann's address to his own account before ann ever logged
        # into the forge, and made it his primary one.
        forge = FakeForge(
            [{"login": "bob", "email": ANN["email"], "login_name": "sub-bob"}]
        )
        client = _client(forge, DIRECTORY)

        granted = await client.grant_user_repo_access(
            ANN["email"], VAULT, username="ann", sub="sub-ann"
        )

        assert granted is False
        assert forge.collaborators == {}
        assert forge.relinks == [], "bob's account must not be re-linked to ann"
        assert forge.created == [], "no second account for an address in use"

    @pytest.mark.asyncio
    async def test_a_stale_subject_is_healed_as_before(self):
        # A Keycloak change left ann's account on a subject nobody holds.
        forge = FakeForge(
            [{"login": "ann", "email": ANN["email"], "login_name": "sub-gone"}]
        )
        client = _client(forge, DIRECTORY)

        assert await client.grant_user_repo_access(ANN["email"], VAULT, sub="sub-ann")

        assert forge.relinks == [("ann", {"source_id": 1, "login_name": "sub-ann"})]
        assert forge.collaborators == {VAULT: {"ann"}}

    @pytest.mark.asyncio
    async def test_the_subject_wins_over_the_address(self):
        # Ann's account carries an older address; bob's carries hers.
        forge = FakeForge(
            [
                {"login": "bob", "email": ANN["email"], "login_name": "sub-bob"},
                {"login": "ann", "email": "ann@old.test", "login_name": "sub-ann"},
            ]
        )
        client = _client(forge, DIRECTORY)

        assert await client.grant_user_repo_access(ANN["email"], VAULT, sub="sub-ann")

        assert forge.collaborators == {VAULT: {"ann"}}
        assert forge.relinks == []

    @pytest.mark.parametrize(
        "account",
        [
            {"login": "srw", "email": ANN["email"], "source_id": 0},
            {"login": "root", "email": ANN["email"], "is_admin": True},
        ],
        ids=["service-account", "forge-admin"],
    )
    @pytest.mark.asyncio
    async def test_the_service_account_and_admins_are_nobodys_account(self, account):
        forge = FakeForge([account])
        client = _client(forge, DIRECTORY)

        assert not await client.grant_user_repo_access(
            ANN["email"], VAULT, username="ann", sub="sub-ann"
        )

        assert forge.relinks == []
        assert forge.collaborators == {}

    @pytest.mark.asyncio
    async def test_without_a_directory_another_subject_is_never_re_linked(self):
        forge = FakeForge(
            [{"login": "ann", "email": ANN["email"], "login_name": "sub-other"}]
        )
        client = _client(forge, None)

        assert not await client.grant_user_repo_access(
            ANN["email"], VAULT, sub="sub-ann"
        )
        assert forge.relinks == []

    @pytest.mark.asyncio
    async def test_a_new_user_gets_an_account_linked_to_their_subject(self):
        forge = FakeForge([])
        client = _client(forge, DIRECTORY)

        assert await client.grant_user_repo_access(
            ANN["email"], VAULT, username="ann", sub="sub-ann"
        )

        assert [c["login_name"] for c in forge.created] == ["sub-ann"]
        assert forge.collaborators == {VAULT: {"ann"}}


class TestWithoutASubject:
    @pytest.mark.asyncio
    async def test_the_address_holders_own_account_is_used(self):
        forge = FakeForge(
            [{"login": "ann", "email": ANN["email"], "login_name": "sub-ann"}]
        )
        client = _client(forge, DIRECTORY)

        assert await client.grant_user_repo_access(ANN["email"], VAULT)
        assert forge.collaborators == {VAULT: {"ann"}}

    @pytest.mark.asyncio
    async def test_an_account_of_another_user_is_refused(self):
        forge = FakeForge(
            [{"login": "bob", "email": ANN["email"], "login_name": "sub-bob"}]
        )
        client = _client(forge, DIRECTORY)

        assert not await client.grant_user_repo_access(ANN["email"], VAULT)
        assert forge.collaborators == {}


class TestRevoke:
    @pytest.mark.asyncio
    async def test_revoking_one_user_never_touches_a_squatter(self):
        forge = FakeForge(
            [{"login": "bob", "email": ANN["email"], "login_name": "sub-bob"}]
        )
        forge.collaborators[VAULT] = {"bob"}
        client = _client(forge, DIRECTORY)

        assert await client.revoke_user_repo_access(ANN["email"], VAULT, sub="sub-ann")

        assert forge.removed == []
        assert forge.relinks == []

    @pytest.mark.asyncio
    async def test_revoking_finds_the_account_by_subject(self):
        forge = FakeForge(
            [{"login": "ann", "email": "ann@old.test", "login_name": "sub-ann"}]
        )
        forge.collaborators[VAULT] = {"ann"}
        client = _client(forge, DIRECTORY)

        assert await client.revoke_user_repo_access(ANN["email"], VAULT, sub="sub-ann")
        assert forge.removed == [(VAULT, "ann")]


@pytest.fixture
def forge_env(monkeypatch):
    monkeypatch.setenv("GITEA_URL", "https://git.example.test")
    monkeypatch.setenv("GITEA_INTERNAL_URL", "http://srw-gitea:3000")
    monkeypatch.setenv("GITEA_SSH_EXTERNAL_HOST", "ssh.git.example.test")
    monkeypatch.setenv("GITEA_ADMIN_USER", "srw")


class TestManagedRepositoryUrls:
    @pytest.mark.parametrize(
        "url",
        [
            "https://git.example.test/srw/project-0a1b2c3d-knowledge.git",
            "https://git.example.test/SRW/project-0a1b2c3d-knowledge",
            "http://srw-gitea:3000/srw/project-0a1b2c3d-knowledge.git",
            "http://srw-gitea.srw.svc.cluster.local:3000/srw/x.git",
            "git@git.example.test:srw/project-0a1b2c3d-knowledge.git",
            "ssh://git@ssh.git.example.test:2222/srw/x.git",
        ],
    )
    def test_a_managed_repository_is_recognised(self, forge_env, url):
        assert gitea_mod.names_managed_forge_repository(url)

    @pytest.mark.parametrize(
        "url",
        [
            "https://git.example.test/ann/own-notes.git",
            "https://github.com/srw/project-0a1b2c3d-knowledge.git",
            "https://git.example.test/",
            "",
        ],
    )
    def test_anything_else_is_not(self, forge_env, url):
        assert not gitea_mod.names_managed_forge_repository(url)

    def test_a_public_path_prefix_is_followed(self, monkeypatch):
        monkeypatch.setenv("GITEA_URL", "https://srw.example.test/git")
        monkeypatch.delenv("GITEA_INTERNAL_URL", raising=False)
        monkeypatch.setenv("GITEA_ADMIN_USER", "srw")

        assert gitea_mod.names_managed_forge_repository(
            "https://srw.example.test/git/srw/project-0a1b2c3d-knowledge.git"
        )
        assert not gitea_mod.names_managed_forge_repository(
            "https://srw.example.test/git/ann/notes.git"
        )

    def test_no_forge_configured_matches_nothing(self, monkeypatch):
        for name in (
            "GITEA_URL",
            "GITEA_INTERNAL_URL",
            "GITEA_SSH_INTERNAL_HOST",
            "GITEA_SSH_EXTERNAL_HOST",
        ):
            monkeypatch.delenv(name, raising=False)
        assert not gitea_mod.names_managed_forge_repository(
            "https://git.example.test/srw/x.git"
        )

    def test_a_kb_connector_url_on_a_managed_repository_is_refused(self, forge_env):
        with pytest.raises(HTTPException) as exc:
            validate_kb_repository_url(
                "https://git.example.test/srw/project-0a1b2c3d-knowledge.git"
            )
        assert exc.value.status_code == 400
        assert exc.value.detail == MANAGED_REPOSITORY_CONNECTOR_REFUSED

    def test_a_users_own_repository_on_the_forge_stays_allowed(self, forge_env):
        url = "https://git.example.test/ann/own-notes.git"
        assert validate_kb_repository_url(url) == url

    def test_an_external_vault_attach_on_a_managed_repository_is_refused(
        self, forge_env
    ):
        from orchestrator.services.project_provisioning import kb_vault_plan

        with pytest.raises(HTTPException) as exc:
            kb_vault_plan(
                "https://git.example.test/srw/project-0a1b2c3d-knowledge.git",
                "main",
                {},
                "github",
            )
        assert exc.value.detail == MANAGED_REPOSITORY_CONNECTOR_REFUSED
