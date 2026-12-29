"""Transactional desired-state operations shared by HTTP, MCP and CLI."""

from copy import deepcopy
import json
from uuid import UUID, uuid4

from fastapi import HTTPException

from orchestrator.security.access import require_token_scopes
from orchestrator.security.config_redaction import redact_public_config_override
from orchestrator.services.config_overrides import refuse_hidden_values
from orchestrator.security.crypto import encrypt
from orchestrator.services.connector_secrets import (
    CONNECTOR_SECRET_DETAIL,
    is_connector_secret_name,
)
from orchestrator.services.datasource_policy_errors import (
    DatasourceMaterializationAuthorizationError,
    DatasourceProjectAuthorizationError,
    DatasourceScopeAuthorizationError,
    DatasourcePolicyConflictError,
    DatasourcePolicyValidationError,
)
from orchestrator.services.live.voice_sharing import (
    refuse_manifest_of_a_global_voice,
)
from orchestrator.services.manifest_authority import ManifestAuthority
from orchestrator.services.manifest_resolution import LiveManifestResolver
from orchestrator.services.manifest_store import (
    LIST_LIMIT,
    ManifestStore,
    resource_key,
    resource_view,
)
from shared.manifests import API_VERSION, parse_documents
from shared.manifests.resolution import content_revision
from shared.network_tiers import InvalidNetworkSettings, NetworkTierRefused

#: What a personal access token needs, beside the route's ``resources:write``,
#: for a document of this kind. A Job starts work; a Project creates or
#: changes a project, down to what its officer may spend.
#: Both kinds are top-level documents only: a Project's inline children are
#: Experts, Connectors and templates.
_CONTENT_SCOPES = {"Job": "jobs:write", "Project": "projects:write"}


def _for_reader(view, full_fidelity):
    """Finish a resource view for its reader, in place, and return it.

    A reader below owner gets the document through the public redactor.
    ``redacted`` says whether that changed anything. A redacted document is
    not the stored one: applied back, it would drop what was hidden, so a
    client must not treat it as an export.
    """
    if full_fidelity:
        view["redacted"] = False
        return view
    stored = view["resource"]
    view["resource"] = redact_public_config_override(deepcopy(stored))
    view["redacted"] = view["resource"] != stored
    return view


class ManifestResourceService:
    def __init__(
        self,
        db,
        *,
        admit_job=None,
        project_activation=None,
        delete_project=None,
        provisioning=None,
    ):
        self.db = db
        self.provisioning = provisioning
        self.store = ManifestStore(db)
        self.admit_job = admit_job
        self.project_activation = project_activation
        #: ``delete_project(project_id, *, user, expected_resource)``: the
        #: project delete (``services.projects.delete_project``), so a
        #: linked Project leaves what a REST delete leaves. Required: without
        #: it a Project delete answers 503 rather than deleting only the row.
        self.delete_project = delete_project

    async def full_fidelity(self, row, user):
        """Whether ``user`` reads ``row``'s stored document unredacted.

        An admin, or the owner of the scope the resource lives in: the Account
        itself, or the Project's owner role (a Project row answers to its
        linked project, not the Account scope its document was authored in).
        Export and re-apply need that fidelity. Every reader below owner — a
        Project viewer or editor, a caller who only sees an Expert — gets the
        view ``public_project`` serves, through the same redactor, because a
        migrated project's documents carry its config override verbatim.
        """
        if user.get("is_admin"):
            return True
        if row["kind"] == "Project" and row.get("linked_id"):
            scope = {"kind": "Project", "name": str(row["linked_id"])}
        else:
            scope = row["document"]["metadata"].get("scope") or {}
        if scope.get("kind") == "Account":
            return str(scope.get("name")) == str(user["id"])
        if scope.get("kind") == "Project":
            role = await self.db.get_user_role_in_project(
                str(scope["name"]), str(user["id"])
            )
            return role == "owner"
        return False

    async def reader_view(self, row, user, **extra):
        view = {**resource_view(row), **extra}
        return _for_reader(view, await self.full_fidelity(row, user))

    async def resolve(self, documents, user, *, request=None, default_scope=None):
        # What a reader below owner exported holds marks for hidden values.
        for doc in documents:
            refuse_hidden_values(
                doc, field=f"{doc['kind']}/{doc['metadata'].get('name')}"
            )
        authority = ManifestAuthority(self.db, user, request=request)
        resolver = LiveManifestResolver(self.store, authority)
        return await resolver.prepare(documents, default_scope=default_scope)

    async def preview(
        self, source, user, *, request=None, format="yaml", default_scope=None
    ):
        resolver = await self.resolve(
            parse_documents(source, format=format),
            user,
            request=request,
            default_scope=default_scope,
        )
        resolved = [
            resolver.prepared[resource_key(doc)]["resolved"]
            for doc in resolver.documents
        ]
        if not user.get("is_admin"):
            # Resolution inlines every referenced stored resource after only a
            # READ check, so a viewer's preview could carry another scope's
            # override layers. The caller's own ``documents`` are unchanged.
            resolved = [redact_public_config_override(doc) for doc in resolved]
        return {
            "apiVersion": API_VERSION,
            "operation": "preview",
            "resolution": "stored",
            "admissionReady": False,
            "documents": resolver.documents,
            "resolved": resolved,
            "dependencies": resolver.observed,
            "planRevision": resolver.plan_revision(default_scope),
            "pendingChecks": [
                "backendAvailability",
                "imageResolution",
                "workspaceInstances",
                "executionAdmission",
            ],
            "effects": [],
        }

    async def apply(
        self,
        source,
        user,
        *,
        request=None,
        format="yaml",
        default_scope=None,
        expected_versions=None,
        plan_revision=None,
        idempotency_key=None,
    ):
        documents = parse_documents(source, format=format)
        # Before the transaction, so an idempotent replay is checked as well.
        # Never at job admission: that is the transaction's last step, and it
        # can run with a user dict that no longer says how the caller
        # authenticated, which would skip the check without a trace.
        needed = sorted(
            {
                _CONTENT_SCOPES[doc["kind"]]
                for doc in documents
                if doc["kind"] in _CONTENT_SCOPES
            }
        )
        if needed:
            await require_token_scopes(
                request, self.db, user, *needed, resource_type="manifest"
            )
        expected_versions = expected_versions or {}
        request_revision = content_revision(
            {
                "documents": documents,
                "scope": default_scope,
                "expectedVersions": expected_versions,
                "planRevision": plan_revision,
            }
        )
        storage_projects = []
        async with self.db.transaction_scope():
            await self.store.lock_catalog()
            if idempotency_key:
                old_operation = await self.db.fetchrow(
                    "SELECT request_revision,result FROM srw_manifest_operations WHERE owner_id=$1 AND idempotency_key=$2",
                    UUID(str(user["id"])),
                    idempotency_key,
                )
                if old_operation:
                    if old_operation["request_revision"] != request_revision:
                        raise HTTPException(
                            409,
                            "Idempotency key was used for a different apply request.",
                        )
                    result = (
                        json.loads(old_operation["result"])
                        if isinstance(old_operation["result"], str)
                        else old_operation["result"]
                    )
                    authority = ManifestAuthority(self.db, user, request=request)
                    for item in result["resources"]:
                        current = await self.store.by_id(item["uid"])
                        if not current:
                            raise HTTPException(
                                409, "An operation resource has since been deleted."
                            )
                        await authority.resource(current)
                        _for_reader(item, await self.full_fidelity(current, user))
                    return result
            resolver = await self.resolve(
                documents, user, request=request, default_scope=default_scope
            )
            if plan_revision and plan_revision != resolver.plan_revision(default_scope):
                raise HTTPException(
                    409,
                    {
                        "code": "DependencyChanged",
                        "message": "The reviewed plan changed; preview it again.",
                    },
                )
            unknown_versions = set(expected_versions) - set(resolver.candidates)
            if unknown_versions:
                raise HTTPException(
                    422,
                    "An expected resource version does not identify a resource in this apply.",
                )
            identities = {}
            old_rows = {}
            for key, doc in resolver.candidates.items():
                old = await self.store.by_name(
                    doc["kind"], doc["metadata"]["scope"], doc["metadata"]["name"]
                )
                old_rows[key] = old
                identities[key] = old["id"] if old else uuid4()
                if old and old["document"] != resolver.prepared[key]["document"]:
                    await refuse_manifest_of_a_global_voice(self.db, old, user)
            # All validation precedes project/domain identity materialization.
            for project_id, project in resolver.projects.items():
                prepared = resolver.prepared[resource_key(project)]
                if self.project_activation:
                    await self.project_activation(
                        prepared, user, request=request, validate_only=True
                    )
                elif (
                    prepared["resolved"]["spec"].get("team", {}).get("state")
                    == "Active"
                ):
                    raise HTTPException(
                        422,
                        "Active team reconciliation is not available on this installation.",
                    )
                if project_id not in resolver.authority.new_projects:
                    # Connector defaults are the Project owner's (slice D3c).
                    from orchestrator.services.project_connectors import (
                        require_connector_defaults_authority,
                    )

                    await require_connector_defaults_authority(
                        self.db,
                        prepared["document"],
                        user,
                        project_id=project_id,
                        previous=old_rows[resource_key(project)],
                    )
                if project_id in resolver.authority.new_projects:
                    await self.db.create_project(
                        project["metadata"]["name"],
                        description=project["spec"].get("description"),
                        manifest_project_id=UUID(project_id),
                    )
                    await self.db.add_project_member(
                        project_id,
                        project["metadata"]["scope"]["name"],
                        "owner",
                        defer_manifest=True,
                    )

            saved = {}
            ordered = sorted(
                resolver.candidates,
                key=lambda key: (resolver.candidates[key]["kind"] != "Project", key),
            )
            for key in ordered:
                prepared = resolver.prepared[key]
                doc, old = prepared["document"], old_rows[key]
                manager_key = resolver.managed.get(key)
                manager_id = identities[manager_key] if manager_key else None
                if old and old.get("managed_by") != manager_id:
                    raise HTTPException(
                        409,
                        "Resource management differs; an inline child cannot adopt or overwrite an independent definition.",
                    )
                dependencies = []
                for dependency in prepared["dependencies"]:
                    dependency = deepcopy(dependency)
                    if dependency.get("key") in identities:
                        dependency["uid"] = str(identities[dependency["key"]])
                    if dependency not in dependencies:
                        dependencies.append(dependency)
                if doc["kind"] == "Project":
                    # What this person applied (slice D3c): later refreshes
                    # tell their entries from it, the next apply compares to it.
                    from orchestrator.services.project_connectors import (
                        applied_dependency,
                    )

                    dependencies.append(applied_dependency(doc, user["id"]))
                prepared["dependencies"] = dependencies
                expected = expected_versions.get(key)
                if manager_key and old:
                    # Parent desired-state version owns all managed child updates.
                    parent_old = old_rows[manager_key]
                    if (
                        parent_old
                        and expected_versions.get(manager_key)
                        != parent_old["resource_version"]
                        and (
                            old["document"] != doc
                            or old["resolved"] != prepared["resolved"]
                        )
                    ):
                        raise HTTPException(
                            409,
                            "Updating managed definitions requires the owning Project's expected version.",
                        )
                    expected = old["resource_version"]
                scope = doc["metadata"]["scope"]
                await self.store.lock_identity(doc)
                row, changed = await self.store.save(
                    doc,
                    prepared["resolved"],
                    prepared["revision"],
                    dependencies,
                    owner_id=scope["name"]
                    if scope["kind"] == "Account"
                    else user["id"],
                    project_id=scope["name"]
                    if scope["kind"] == "Project"
                    else prepared.get("project_id"),
                    linked_id=prepared.get("project_id"),
                    managed_by=manager_id,
                    expected_version=expected,
                    uid=identities[key],
                )
                saved[key] = (row, changed)
            from orchestrator.services.manifest_experts import sync_expert_identity
            from orchestrator.services.manifest_projects import sync_project_identity

            for row, changed in saved.values():
                if changed and row["kind"] == "Expert":
                    await sync_expert_identity(self.db, row)
            # An active Project points only at a complete committed candidate.
            for project_id, project in resolver.projects.items():
                key = resource_key(project)
                row, _ = saved[key]
                prepared = resolver.prepared[key]
                await sync_project_identity(self.db, row)
                from orchestrator.services.project_workspace_defaults import (
                    sync_manifest_defaults,
                )

                await sync_manifest_defaults(self.db, row)
                if self.project_activation:
                    await self.project_activation(
                        prepared, user, request=request, validate_only=False
                    )
                from orchestrator.services.manifest_retirement import (
                    retire_removed_children,
                )

                await retire_removed_children(
                    self.db,
                    row["id"],
                    [
                        identities[child_key]
                        for child_key, manager_key in resolver.managed.items()
                        if manager_key == key
                    ],
                )
                await self.db.execute(
                    "UPDATE srw_resources SET active_revision=$2 WHERE id=$1",
                    row["id"],
                    row["revision"],
                )
                row["active_revision"] = row["revision"]
                # A Project's connector entries are its links (slice D3c):
                # link what it names, unlink what it dropped, then list any
                # link it leaves out (its knowledge base, which stays).
                from orchestrator.services.project_connector_defaults import (
                    sync_manifest_connector_defaults,
                )
                from orchestrator.services.project_connectors import (
                    refresh_project,
                    sync_project_connector_links,
                )

                await sync_project_connector_links(
                    self.db, row, user, previous=old_rows[key]
                )
                _, refreshed = await refresh_project(
                    self.db, project_id, author=str(user["id"])
                )
                if refreshed is not None:
                    row = refreshed
                    saved[key] = (row, True)
                await sync_manifest_connector_defaults(
                    self.db, row, author=str(user["id"])
                )

                from orchestrator.services.manifest_officers import reconcile_officers

                await reconcile_officers(self.db, row, old_rows[key], user, request)
                if self.provisioning is not None:
                    from orchestrator.services import officer_storage

                    old = old_rows[key]
                    if row["document"]["spec"].get("officers"):
                        if await officer_storage.prepare(
                            self.provisioning, str(project_id)
                        ):
                            # The connector write publishes its Project revision under
                            # this same catalog lock. Save it in the operation receipt.
                            saved[key] = (await self.store.by_id(row["id"]), True)
                        storage_projects.append(project_id)
                    elif old and old["document"]["spec"].get("officers"):
                        storage_projects.append(project_id)

            executions = {}
            for key, (row, _) in saved.items():
                if row["kind"] != "Job":
                    continue
                existing = await self.db.fetchrow(
                    "SELECT work_id FROM srw_execution_specs WHERE resource_id=$1",
                    row["id"],
                )
                if existing:
                    executions[key] = str(existing["work_id"])
                elif self.admit_job:
                    try:
                        admitted = await self.admit_job(
                            resolver.prepared[key], row, user, request=request
                        )
                    except (
                        DatasourceMaterializationAuthorizationError,
                        DatasourceProjectAuthorizationError,
                        DatasourceScopeAuthorizationError,
                    ):
                        raise HTTPException(
                            403,
                            "Execution owner or connector authority changed before admission.",
                        ) from None
                    except DatasourcePolicyConflictError:
                        raise HTTPException(
                            409, "Connector policy changed; preview and apply again."
                        ) from None
                    except DatasourcePolicyValidationError:
                        raise HTTPException(
                            422, "Invalid connector policy selection."
                        ) from None
                    except (NetworkTierRefused, InvalidNetworkSettings) as exc:
                        from orchestrator.services.workspace_defaults_resolution import (
                            network_http_error,
                        )

                        raise network_http_error(exc) from None
                    executions[key] = str(admitted)
                else:
                    raise HTTPException(
                        503, "Manifest execution admission is unavailable."
                    )
            result = {
                "apiVersion": API_VERSION,
                "operation": "apply",
                "operationId": str(uuid4()),
                "resources": [
                    {**resource_view(row), "changed": changed}
                    for row, changed in saved.values()
                ],
                "executions": executions,
            }
            await self.db.execute(
                "INSERT INTO srw_manifest_operations(id,owner_id,idempotency_key,request_revision,result) VALUES($1,$2,$3,$4,$5::jsonb)",
                UUID(result["operationId"]),
                UUID(str(user["id"])),
                idempotency_key,
                request_revision,
                json.dumps(result),
            )
            response = {
                **result,
                "resources": [
                    await self.reader_view(row, user, changed=changed)
                    for row, changed in saved.values()
                ],
            }

        for project_id in storage_projects:
            await officer_storage.drain(self.provisioning, project_id=project_id)
        return response

    async def get(self, resource_id, user, *, request=None):
        row = await self.store.by_id(resource_id)
        if not row:
            raise HTTPException(404, "Resource does not exist.")
        await ManifestAuthority(self.db, user, request=request).resource(row)
        result = await self.reader_view(row, user)
        if row["kind"] == "Job":
            job = await self.db.fetchrow(
                "SELECT j.id,j.status,j.error_message FROM srw_execution_specs s JOIN jobs j ON s.work_id=j.id WHERE s.resource_id=$1",
                row["id"],
            )
            result["status"] = (
                {"workId": str(job["id"]), "phase": job["status"]}
                if job
                else {"phase": "PendingAdmission"}
            )
            if job:
                snapshot = await self.store.execution("Job", str(job["id"]))
                result["status"]["executionId"] = str(snapshot["id"])
                result["status"]["harnessAdapter"] = snapshot["harness_adapter"]
                attempt = await self.db.fetchrow(
                    "SELECT attempt,phase,exit_code,image_id,reported_outcome,cleaned_at FROM srw_execution_attempts WHERE execution_id=$1 ORDER BY attempt DESC LIMIT 1",
                    snapshot["id"],
                )
                if attempt:
                    result["status"]["attempt"] = {
                        "number": attempt["attempt"],
                        "phase": attempt["phase"],
                        "exitCode": attempt["exit_code"],
                        "imageId": attempt["image_id"],
                        "reportedOutcome": attempt["reported_outcome"],
                        "cleaned": attempt["cleaned_at"] is not None,
                    }
                workspace = await self.db.fetchrow(
                    "SELECT i.id,i.status,i.generation FROM srw_execution_workspace_bindings b JOIN srw_workspace_instances i ON i.id=b.instance_id WHERE b.execution_id=$1",
                    snapshot["id"],
                )
                if workspace:
                    result["status"]["workspace"] = {
                        "uid": str(workspace["id"]),
                        "status": workspace["status"],
                        "generation": workspace["generation"],
                    }
        return result

    async def list(self, user, *, scope=None, kind=None, name=None, request=None):
        """The resources of one scope the caller may see, at most ``LIST_LIMIT``.

        ``truncated`` says the scope holds more rows than one call returns.
        It is decided from the store's count, one row past the limit and
        before the visibility filter: the filter only shrinks a page, so the
        length of ``resources`` cannot say whether rows were left out. A
        ``kind`` and a ``name`` together identify at most one resource.
        """
        authority = ManifestAuthority(self.db, user, request=request)
        scope = await authority.scope(scope)
        rows = await self.store.list_scope(
            scope, kind=kind, name=name, limit=LIST_LIMIT + 1
        )
        visible = []
        for row in rows[:LIST_LIMIT]:
            try:
                await authority.resource(row)
            except HTTPException as error:
                if error.status_code in (403, 404):
                    continue
                raise
            visible.append(await self.reader_view(row, user))
        return {"resources": visible, "truncated": len(rows) > LIST_LIMIT}

    async def delete(self, resource_id, user, *, expected_version, request=None):
        """Delete a resource at ``expected_version``.

        A linked Project is deleted by the project delete, outside any
        catalog transaction (its external calls must not hold the catalog
        lock). Its version is compared in the delete's decision transaction,
        before anything outside the database is touched. The body is
        ``{"deleted": true, "uid": ...}`` once the project row is gone, or
        ``{"deleted": false, "deleting": true, ...}`` (HTTP 202) when the
        decided delete must finish in the background.
        """
        row = await self.store.by_id(resource_id)
        if not row:
            raise HTTPException(404, "Resource does not exist.")
        linked_project = row["kind"] == "Project" and row.get("linked_id")
        await ManifestAuthority(self.db, user, request=request).resource(
            row, write=True, allow_deleting=bool(linked_project)
        )
        if row["kind"] == "Project":
            # After the role check, so a resource the caller cannot write
            # answers as it always did. A stored Job needs no second scope
            # here: its delete removes the definition only, and unfinished
            # work blocks it.
            await require_token_scopes(
                request,
                self.db,
                user,
                _CONTENT_SCOPES["Project"],
                resource_type="manifest",
                resource_id=str(row["id"]),
            )
        if linked_project:
            role = await self.db.get_user_role_in_project(
                str(row["linked_id"]), str(user["id"])
            )
            if role != "owner" and not user.get("is_admin"):
                await ManifestAuthority(self.db, user, request=request).deny(
                    "Project deletion requires its owner."
                )
            if self.delete_project is None:
                raise HTTPException(503, "Project deletion is unavailable.")
            result = await self.delete_project(
                str(row["linked_id"]),
                user=user,
                expected_resource=(str(row["id"]), expected_version),
            )
            if result.get("status") == "deleted":
                return {"deleted": True, "uid": str(row["id"])}
            return {
                "deleted": False,
                "deleting": True,
                "uid": str(row["id"]),
                "detail": result.get("detail"),
            }
        await self.store.delete(row, expected_version=expected_version)
        return {"deleted": True, "uid": str(row["id"])}

    async def put_secret(
        self, user, *, scope, name, values, expected_version=None, request=None
    ):
        authority = ManifestAuthority(self.db, user, request=request)
        scope = await authority.scope(scope, write=True)
        await authority.secret(scope)
        if is_connector_secret_name(name):
            # A Connector's secret is written with its datasource row, and
            # must stay what that row holds (connector_secrets).
            raise HTTPException(409, CONNECTOR_SECRET_DETAIL)
        async with self.db.transaction_scope():
            await self.store.lock_catalog()
            old = await self.db.fetchrow(
                "SELECT id,version FROM srw_resource_secrets WHERE scope_kind=$1 AND scope_name=$2 AND name=$3 FOR UPDATE",
                scope["kind"],
                scope["name"],
                name,
            )
            if (
                old
                and old["version"] != expected_version
                or not old
                and expected_version is not None
            ):
                raise HTTPException(
                    409,
                    "Credential version changed; supply the current version to replace it.",
                )
            ciphertext = encrypt(json.dumps(values))
            row = await self.db.fetchrow(
                """INSERT INTO srw_resource_secrets(scope_kind,scope_name,name,owner_id,ciphertext,keys)
                VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT(scope_kind,scope_name,name)
                DO UPDATE SET ciphertext=EXCLUDED.ciphertext,keys=EXCLUDED.keys,version=srw_resource_secrets.version+1,updated_at=now()
                RETURNING id,version""",
                scope["kind"],
                scope["name"],
                name,
                UUID(str(user["id"])),
                ciphertext,
                sorted(values),
            )
            return {
                "uid": str(row["id"]),
                "resourceVersion": row["version"],
                "scope": scope,
                "name": name,
                "keys": sorted(values),
            }
