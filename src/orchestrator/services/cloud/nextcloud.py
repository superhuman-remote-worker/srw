"""NextcloudBackend — ``MainCloudBackend`` implementation for Nextcloud.

Phase 1.5 hardening pass over the Phase 1 refactor. Changes vs. Phase 1:

* Soft failures now raise ``CloudBackendError`` with mapped
  ``CloudBackendErrorKind`` values. ``ensure_*`` return types are
  non-Optional — callers either get a ``Handle`` or an exception.
  ``resolve_user_identity`` and ``get_user_home`` still return
  ``Optional[...]`` because "user not found" is a valid state.
* HTML-redirect assertion: if a response arrives with a
  ``text/html`` body we raise ``AUTHENTICATION_FAILED`` instead of
  silently parsing garbage. This guards against the
  ``OCS-APIRequest: true`` header accidentally being dropped.
* User lookup now uses ``/ocs/v2.php/cloud/users/details?search=``
  with a client-side exact-match filter. More reliable than the
  legacy two-pass exact-ID + search strategy.
* ``share_session_folder`` is throttled by a client-side leaky bucket
  at ~15 events / 10 min (below the NC 30.0.10+ server ceiling of
  20/10min).
* ``revoke_session_share`` now issues the real OCS DELETE call.

Uses two Nextcloud APIs:
  * Group Folders API:  ``/index.php/apps/groupfolders/folders``
  * Provisioning API:   ``/ocs/v2.php/cloud/``
"""

from __future__ import annotations

import itertools
import hashlib
import logging
import math
import os
import re
import time
from collections.abc import Awaitable, Callable, Mapping
from datetime import datetime, timezone
from typing import Any, Optional
from urllib.parse import quote, unquote, urlencode, urlsplit

import httpx

from orchestrator.services.cloud._propfind import (
    first_href_path as _first_href_path,
    hrefs_outside_prefix,
    parse_propfind_entries,
)
from orchestrator.services.cloud.base import (
    CanaryFixture,
    CloudMountSubject,
    HealthStatus,
    RcloneMountSpec,
    RoReaderGrant,
    UserHome,
)
from orchestrator.services.cloud.backend_instance_authority import (
    main_cloud_installation_proof_sha256,
)
from orchestrator.services.cloud.capabilities import (
    CHECKOUT_WRITE_BACK,
    CloudCapability,
    ProviderCapabilities,
)
from orchestrator.services.cloud.config import NextcloudSettings
from orchestrator.services.cloud.etag_baseline import (
    PropfindError,
    capture_etag_baseline,
)
from orchestrator.services.cloud.errors import CloudBackendError, CloudBackendErrorKind
from orchestrator.services.cloud.handles import (
    GroupId,
    ProjectFolderEntry,
    ProjectFolderHandle,
    SessionFolderHandle,
    ShareHandle,
    UserId,
)
from orchestrator.services.cloud.nextcloud_agent_credential import (
    AGENT_CLIENT_USER_AGENT,
    NextcloudAgentServiceCredential,
)
from orchestrator.services.cloud.nextcloud_user_root import NextcloudUserRootGrant
from orchestrator.services.cloud.retry import LeakyBucket
from orchestrator.services.cloud.telemetry import instrument_backend_op
from orchestrator.services.cloud.protected_reader_authority import (
    ProtectedNextcloudReaderGrantPlan,
)
from orchestrator.services.cloud.protected_effect_contract import (
    NextcloudEffectFenceIntent,
    adopt_protected_effect_installation_attestation,
)
from shared.http_no_cookies import NoCookieJar

logger = logging.getLogger(__name__)

BACKEND_ID = "nextcloud"

_ALL_PERMISSIONS = 31  # read(1) + update(2) + create(4) + delete(8) + share(16)
_SESSION_SHARE_PERMISSIONS = 15  # same minus share
_READ_PERMISSION = 1  # read only — the protected-mode RO reader grant

#: A per-folder grant's Group Folder permissions by kind: the reader reads,
#: the writer reads, updates, creates and deletes; neither may share.
_FOLDER_GRANT_PERMISSIONS = {"reader": _READ_PERMISSION, "writer": 15}
#: The only principals and groups the per-folder grant methods create or
#: delete (``folder_grants`` names them after the grant row), so a revoke
#: can never remove any other account.
_FOLDER_PRINCIPAL_RE = re.compile(r"srw-(reader|writer)-f-([0-9a-f]{32})\Z")
_FOLDER_GROUP_RE = re.compile(r"srw-(rog|rwg)-f-([0-9a-f]{32})\Z")
_FOLDER_GROUP_KIND = {"rog": "reader", "rwg": "writer"}
#: The one grant kind a project mount at each level may carry (as
#: ``folder_grants.KIND_FOR_ACCESS``).
_FOLDER_KIND_FOR_ACCESS = {"read_only": "reader", "read_write": "writer"}
#: A per-folder principal's own quota: it is an ordinary Nextcloud user,
#: but stores nothing of its own (its folder's Group Folder quota is apart).
#: Nextcloud has no per-user or per-group switch for sharing or user
#: lookup, only the installation-wide sharing settings, which SRW leaves
#: to the operator.
_FOLDER_PRINCIPAL_QUOTA = "0 B"

#: user_oidc's settings, read as app config through the provisioning API,
#: and its admin API that finds or creates the account a provider's login
#: signs into (``OcsApiController::createUser``).
_USER_OIDC_CONFIG_PATH = (
    "/ocs/v2.php/apps/provisioning_api/api/v1/config/apps/user_oidc"
)
_USER_OIDC_CREATE_USER_PATH = "/ocs/v2.php/apps/user_oidc/api/v1/user"
_USER_OIDC_MAPPING_UID_RE = re.compile(r"provider-(\d+)-mappingUid\Z")

#: Nextcloud names its PHP session cookie after the installation's instance id
#: (``OC::initSession`` uses ``OC_Util::getInstanceId()``), which is ``oc`` and
#: ten lower-case letters and digits on a current install (older ownCloud
#: upgrades kept longer ones). Its other cookies (``oc_sessionPassphrase``,
#: ``nc_sameSiteCookie*``, ``__Host-nc_*``, a proxy's own) never have this
#: shape: they carry an underscore or another prefix.
_INSTANCE_ID_COOKIE_RE = re.compile(r"oc[A-Za-z0-9]{10,32}")
#: The page that starts a session without a login, so its response names the
#: session cookie. ``status.php`` starts none.
_INSTANCE_ID_COOKIE_PATH = "/index.php/login"


def instance_id_from_session_cookies(set_cookie_headers: list[str]) -> Optional[str]:
    """The instance id Nextcloud's session cookie is named after, from a
    response's ``Set-Cookie`` headers; ``None`` unless exactly one cookie name
    has the instance-id shape (none, or two different ones, prove nothing)."""
    names = {
        header.split("=", 1)[0].strip()
        for header in set_cookie_headers
        if "=" in header
    }
    matches = {name for name in names if _INSTANCE_ID_COOKIE_RE.fullmatch(name)}
    return matches.pop() if len(matches) == 1 else None


#: The shared clients' (the admin's and agent-service's) timeouts and pool.
_CLIENT_TIMEOUT = httpx.Timeout(connect=5.0, read=30.0, write=30.0, pool=10.0)
_CLIENT_LIMITS = httpx.Limits(max_connections=20, max_keepalive_connections=10)

# Nextcloud 30.0.10+ limits new shares per user on
# /ocs/v2.php/apps/files_sharing/api/v1/shares, by default to 20 per 10
# minutes. agent-service creates every session and job-export share, so that
# limit is the installation's. The chart raises it on the bundled Nextcloud
# (``nextcloud.rateLimits.shareCreate``) and tells the orchestrator the limit
# and its own replica count; each replica's client-side bucket takes its share
# of 75 % of the limit, leaving headroom for clock skew.
_SHARE_RATE_LIMIT_ENV = "NEXTCLOUD_SHARE_RATE_LIMIT"
_SHARE_RATE_PERIOD_ENV = "NEXTCLOUD_SHARE_RATE_PERIOD_SECONDS"
_SHARE_RATE_REPLICAS_ENV = "NEXTCLOUD_SHARE_RATE_REPLICAS"
_SHARE_RATE_LIMIT_DEFAULT = 20
_SHARE_RATE_PERIOD_DEFAULT_SECONDS = 600
_SHARE_RATE_HEADROOM = 0.75


def share_rate_bucket(
    environ: Optional[Mapping[str, str]] = None,
) -> tuple[int, float]:
    """``(events, window_seconds)`` for one replica's share bucket, from the
    chart's ``NEXTCLOUD_SHARE_RATE_*`` env. Upstream 20 per 600 s and one
    replica when unset or invalid (15 per 600 s, as before the env)."""
    env = os.environ if environ is None else environ

    def positive_int(name: str, default: int) -> int:
        raw = (env.get(name) or "").strip()
        if not raw:
            return default
        try:
            value = int(raw)
        except ValueError:
            value = 0
        if value < 1:
            logger.warning(
                "%s=%r is not a positive integer; using %d", name, raw, default
            )
            return default
        return value

    limit = positive_int(_SHARE_RATE_LIMIT_ENV, _SHARE_RATE_LIMIT_DEFAULT)
    period = positive_int(_SHARE_RATE_PERIOD_ENV, _SHARE_RATE_PERIOD_DEFAULT_SECONDS)
    replicas = positive_int(_SHARE_RATE_REPLICAS_ENV, 1)
    return max(1, math.floor(limit * _SHARE_RATE_HEADROOM / replicas)), float(period)


_PROTECTED_EFFECT_CAPABILITY_PATH = (
    "/index.php/apps/srw_protected_effect/api/v1/capability"
)
_PROTECTED_EFFECT_AUTHORITY_HEADER = "X-SRW-Protected-Effect-Authority"
_PROTECTED_EFFECT_SIGNATURE_HEADER = "X-SRW-Protected-Effect-Signature"
_PROTECTED_EFFECT_INSTANCE_HEADER = "X-SRW-Backend-Instance"

_UNRESTRICTABLE_APP_TOKEN = (
    "an app token cannot be restricted to read-only or to one path"
)

#: What Nextcloud delivers (main_cloud_as_connectors.md, "Provider support
#: matrix"). A project folder is mounted as its per-folder grant's principal
#: (``folder_grants``), never as agent-service: a reader for ``read_only``, a
#: writer for ``read_write``. The workspace tier narrows it: a VM's rclone
#: config holds the credential itself, so only the reader is offered there.
NEXTCLOUD_CAPABILITIES = ProviderCapabilities(
    backend_id=BACKEND_ID,
    title="Nextcloud",
    capabilities=(
        CloudCapability(
            "cloud_folder",
            "project",
            "read_only",
            "offered",
            "a reader account allowed to read only this folder; on a VM its "
            "credential sits in the workspace's rclone config, on a Virtual "
            "Session in the executor process, which also refuses writes",
            frozenset({"sandbox", "vm", "virtual"}),
        ),
        CloudCapability(
            "cloud_folder",
            "project",
            "read_write",
            "offered",
            "a writer account per project member that can read and write only "
            "this project's folder; on a Virtual Session it is held in the "
            "executor process for the session's turns",
            frozenset({"sandbox", "virtual"}),
        ),
        CloudCapability(
            "cloud_folder",
            "project",
            "protected",
            "offered",
            "the reader grant as a read-only lower layer; writes stay in an "
            "overlay until the owner approves them in review",
            frozenset({"sandbox"}),
        ),
        CloudCapability(
            "cloud_folder",
            "user_root",
            "read_write",
            "offered",
            "a per-user app token for the user's own files, granted once by the "
            "user (Connect your cloud); it cannot be limited to read-only or to "
            "one folder; on a Virtual Session it is held in the pooled executor "
            "process and dropped when the session's turns leave it",
            frozenset({"sandbox", "virtual"}),
        ),
        CloudCapability(
            "cloud_folder",
            "user_root",
            "read_only",
            "unsupported",
            _UNRESTRICTABLE_APP_TOKEN,
        ),
        CloudCapability(
            "cloud_folder",
            "user_root",
            "protected",
            "unsupported",
            _UNRESTRICTABLE_APP_TOKEN,
        ),
        CloudCapability(
            "cloud_folder_checkout",
            "project",
            "read_only",
            "offered",
            "the folder is copied into the job's repository before it starts; "
            "SRW never applies the copy's changes",
            frozenset({"sandbox", "vm"}),
        ),
        CloudCapability(
            "cloud_folder_checkout",
            "project",
            "reviewed_write_back",
            "offered",
            CHECKOUT_WRITE_BACK,
            frozenset({"sandbox", "vm"}),
        ),
        CloudCapability(
            "cloud_outbox",
            None,
            "read_write",
            "offered",
            "a folder SRW creates in the agent-service account's home and "
            "shares with the execution's owner; a session mounts it with "
            "agent-service's credential (which can still write every project "
            "folder, until slice 7b), so not on a root VM; a Virtual Session "
            "holds that credential in the executor process",
            frozenset({"sandbox", "virtual"}),
        ),
    ),
)


class NextcloudBackend(NextcloudUserRootGrant, NextcloudAgentServiceCredential):
    """Main-cloud backend for Nextcloud.

    Reads configuration from environment variables:
        NEXTCLOUD_URL:            Internal base URL (default: http://localhost:8800)
        NEXTCLOUD_PUBLIC_URL:     Browser-facing URL (default: same as NEXTCLOUD_URL)
        NEXTCLOUD_ADMIN_USER:     Admin username (default: admin)
        NEXTCLOUD_ADMIN_PASSWORD: Admin password (default: admin)
        NEXTCLOUD_AGENT_USER:     Service account username (default: agent-service)
        NEXTCLOUD_AGENT_PASSWORD: Service account password (default: agent-service-dev)

    The admin account signs in with its password on ``_client``;
    agent-service on ``_agent_client``, with the app password it mints with
    its password once per installation (``NextcloudAgentServiceCredential``).
    """

    backend_id = BACKEND_ID
    capabilities = NEXTCLOUD_CAPABILITIES
    #: Its rclone mounts authenticate with a static app password, which the
    #: in-pod plane's supervisor can hold as a config file (connector drivers
    #: D7).
    static_mount_credentials = True
    #: Routing keys and secret-reference fields ``ensure_initialized`` proves:
    #: it connects to the internal URL as the admin account and, when the
    #: protected-effect lane is configured, verifies its signed attestation
    #: (URL, config digest, HMAC key). It never uses the agent account or
    #: the public URL, so a change to those is not proven by the proof.
    attested_fields: frozenset[str] = frozenset(
        {
            "version",
            "backend_id",
            "base_url",
            "admin_user",
            "admin_password",
            "protected_effect_url",
            "protected_effect_config_sha256",
            "protected_effect_hmac_key",
        }
    )

    def __init__(self, settings: NextcloudSettings) -> None:
        # Phase 1.5 parity with OpenCloudBackend (Issue 12): consume a
        # validated ``NextcloudSettings`` built by ``load_main_cloud_config``
        # in ``build_backend`` rather than reading ``NEXTCLOUD_*`` env vars
        # directly. The settings path honors the ``MAIN_CLOUD_*`` aliases, the
        # DB overlay, and ``credentials_ref`` — all of which the old direct
        # ``os.getenv`` constructor silently ignored.
        self._settings = settings
        self._base_url = str(settings.base_url).rstrip("/")
        self._public_url = str(settings.public_url).rstrip("/")
        self._admin_user = settings.admin_user
        self._admin_password = settings.admin_password.get_secret_value()
        self._agent_user = settings.agent_user
        self._agent_password = settings.agent_password.get_secret_value()
        self._protected_effect_url = (
            str(settings.protected_effect_url).rstrip("/")
            if settings.protected_effect_url is not None
            else None
        )
        self._protected_effect_config_sha256 = settings.protected_effect_config_sha256
        self._protected_effect_hmac_key = (
            settings.protected_effect_hmac_key.get_secret_value().encode("utf-8")
            if settings.protected_effect_hmac_key is not None
            else None
        )
        self._initialized = False
        # Where Nextcloud's WebDAV lives, learned in ``ensure_initialized``
        # (``_discover_dav_roots``): the path its hrefs carry before
        # ``/remote.php/dav/`` and the path under ``base_url`` that answers
        # with them. Both are empty unless Nextcloud runs under a webroot it
        # writes into its hrefs (single-origin ``/cloud``).
        self._dav_href_root = ""
        self._dav_request_root = ""
        # The admin's, with client-level auth: never agent-service's.
        self._client: Optional[httpx.AsyncClient] = None
        self._agent_client: Optional[httpx.AsyncClient] = None
        self._protected_effect_client: Optional[httpx.AsyncClient] = None
        self._backend_instance_id: Optional[str] = None
        self._init_agent_secret()
        self._attestation_backend_instance_id: Optional[str] = None
        self._installation_proof_sha256: Optional[str] = None
        # The user_oidc provider ``ensure_user`` creates accounts for, once
        # found (``_account_provider_id``).
        self._account_provider_id_found: Optional[int] = None
        share_events, share_window = share_rate_bucket()
        self._share_bucket = LeakyBucket(
            max_events=share_events,
            window_seconds=share_window,
        )

    # --------------------------------------------------------------- Properties

    @property
    def is_configured(self) -> bool:
        return bool(self._admin_user and self._admin_password)

    @property
    def is_initialized(self) -> bool:
        return self._initialized

    @property
    def backend_instance_id(self) -> Optional[str]:
        return self._backend_instance_id

    @property
    def installation_proof_sha256(self) -> Optional[str]:
        return self._installation_proof_sha256

    @property
    def protected_effect_config_sha256(self) -> Optional[str]:
        return self._protected_effect_config_sha256

    @property
    def protected_effect_hmac_key(self) -> Optional[bytes]:
        # Bytes are returned only to the in-process signer. They are never
        # included in plans, persisted authorities, responses, or logs.
        return self._protected_effect_hmac_key

    def bind_backend_instance(self, backend_instance_id: str) -> None:
        """Bind the DB-adopted installation UUID exactly once."""

        if self._backend_instance_id not in {None, backend_instance_id}:
            raise RuntimeError("Nextcloud backend instance authority changed")
        self._backend_instance_id = backend_instance_id
        self._attestation_backend_instance_id = None

    def prepare_backend_instance_attestation(self, backend_instance_id: str) -> None:
        """Supply a proposed UUID without treating it as routing authority."""

        if not isinstance(backend_instance_id, str) or not backend_instance_id:
            raise ValueError("Nextcloud attestation instance is missing")
        if self._backend_instance_id is not None:
            if self._backend_instance_id != backend_instance_id:
                raise RuntimeError("Nextcloud backend instance authority changed")
            return
        if self._attestation_backend_instance_id not in {
            None,
            backend_instance_id,
        }:
            raise RuntimeError("Nextcloud attestation instance changed")
        self._attestation_backend_instance_id = backend_instance_id

    # ------------------------------------------------------------ WebDAV roots

    @property
    def dav_href_root(self) -> str:
        """The path Nextcloud's hrefs carry before ``/remote.php/dav/``."""
        return self._dav_href_root

    @property
    def dav_request_root(self) -> str:
        """The path under ``base_url`` that serves WebDAV with those hrefs."""
        return self._dav_request_root

    def _dav_path(self, rest: str) -> str:
        """A WebDAV request path relative to ``base_url``; ``rest`` starts
        with ``/remote.php/``."""
        return f"{self._dav_request_root}{rest}"

    def _dav_url(self, rest: str) -> str:
        """An absolute WebDAV URL, as handed to rclone, agents and probes.
        Its path must equal the hrefs Nextcloud answers with: rclone drops
        every entry otherwise, and sabre refuses a MOVE/COPY whose
        ``Destination`` lies outside its base URI."""
        return f"{self._base_url}{self._dav_request_root}{rest}"

    def _dav_href_prefix(self, rest: str) -> str:
        """The prefix this backend's PROPFIND hrefs carry for ``rest``."""
        return f"{self._dav_href_root}{rest}"

    async def _discover_dav_roots(self) -> None:
        """Learn where Nextcloud's WebDAV lives from Nextcloud itself.

        With ``overwritewebroot`` (single-origin: ``/cloud``) Nextcloud
        writes that webroot into every href and into sabre's base URI, for
        every caller, also one that reached it without the prefix. A
        ``Depth: 0`` PROPFIND of the DAV root names the href root; the
        request root is the same path under ``base_url``, used only when it
        verifiably serves WebDAV with those hrefs (the chart's Apache alias).
        A transport error or 5xx fails initialization, as ``status.php``
        does; any other answer keeps today's unprefixed behaviour.
        """
        assert self._client is not None
        dav = "/remote.php/dav/"
        resp = await self._client.request("PROPFIND", dav, headers={"Depth": "0"})
        if resp.status_code >= 500:
            resp.raise_for_status()
        href = _first_href_path(resp.text) if resp.status_code == 207 else None
        if href is None or not href.endswith(dav):
            logger.warning(
                "Nextcloud WebDAV root not discoverable (PROPFIND %s answered "
                "%s); using unprefixed WebDAV paths",
                dav,
                resp.status_code,
            )
            self._dav_href_root = self._dav_request_root = ""
            return
        href_root = href[: -len(dav)].rstrip("/")
        base_path = urlsplit(self._base_url).path.rstrip("/")
        request_root = ""
        if href_root and href_root != base_path:
            if base_path and not href_root.startswith(f"{base_path}/"):
                logger.warning(
                    "Nextcloud names its WebDAV root %s%s, outside the base URL "
                    "path %s; using unprefixed WebDAV requests",
                    href_root,
                    dav,
                    base_path,
                )
            else:
                candidate = href_root[len(base_path) :]
                check = await self._client.request(
                    "PROPFIND", f"{candidate}{dav}", headers={"Depth": "0"}
                )
                if check.status_code >= 500:
                    check.raise_for_status()
                served = (
                    _first_href_path(check.text) if check.status_code == 207 else None
                )
                if served == f"{href_root}{dav}":
                    request_root = candidate
                else:
                    logger.warning(
                        "Nextcloud names its WebDAV root %s%s but %s%s%s does "
                        "not serve it (%s); rclone mounts will list nothing",
                        href_root,
                        dav,
                        self._base_url,
                        candidate,
                        dav,
                        check.status_code,
                    )
        self._dav_href_root = href_root
        self._dav_request_root = request_root
        logger.info(
            "Nextcloud WebDAV: hrefs under '%s%s', requests via '%s%s'",
            href_root,
            dav,
            self._base_url,
            request_root,
        )

    def _protected_effect_origin_path(self, path: str) -> str:
        """Prefix a signed target with the installation path exactly once."""

        if not isinstance(path, str) or not path.startswith("/") or "?" in path:
            raise ValueError("protected Nextcloud effect path is malformed")
        base_path = urlsplit(self._base_url).path.rstrip("/")
        if base_path and (path == base_path or path.startswith(f"{base_path}/")):
            return path
        return f"{base_path}{path}"

    async def fetch_protected_effect_capability(
        self,
    ) -> tuple[dict[str, Any], str]:
        """Fetch the remote app's signed, installation-bound timing contract."""

        self._ensure_ready()
        if self._backend_instance_id is None:
            raise CloudBackendError(
                CloudBackendErrorKind.NOT_SUPPORTED,
                "protected Nextcloud effect lane has no instance authority",
                backend=self.backend_id,
                retryable=False,
            )
        (
            capability,
            signature,
            _attestation,
            _attestation_signature,
        ) = await self._request_protected_effect_capability(self._backend_instance_id)
        return capability, signature

    async def _request_protected_effect_capability(
        self,
        backend_instance_id: str,
    ) -> tuple[dict[str, Any], str, dict[str, Any], str]:
        """Fetch capability bytes during startup or normal effect dispatch."""

        if (
            self._protected_effect_client is None
            or self._protected_effect_config_sha256 is None
            or self._protected_effect_hmac_key is None
        ):
            raise CloudBackendError(
                CloudBackendErrorKind.NOT_SUPPORTED,
                "protected Nextcloud effect lane is not configured",
                backend=self.backend_id,
                retryable=False,
            )
        try:
            response = await self._protected_effect_client.get(
                self._protected_effect_origin_path(_PROTECTED_EFFECT_CAPABILITY_PATH),
                headers={
                    _PROTECTED_EFFECT_INSTANCE_HEADER: backend_instance_id,
                },
            )
            response.raise_for_status()
            self._assert_not_html(response)
            payload = response.json()
        except httpx.HTTPError as exc:
            raise self._map_http_error(exc) from exc
        except (TypeError, ValueError) as exc:
            raise CloudBackendError(
                CloudBackendErrorKind.UNKNOWN,
                "protected Nextcloud effect capability response is malformed",
                backend=self.backend_id,
            ) from exc
        if not isinstance(payload, dict) or set(payload) != {
            "capability",
            "signature",
            "installation_attestation",
            "installation_signature",
        }:
            raise CloudBackendError(
                CloudBackendErrorKind.UNKNOWN,
                "protected Nextcloud effect capability response is malformed",
                backend=self.backend_id,
            )
        capability = payload.get("capability")
        signature = payload.get("signature")
        attestation = payload.get("installation_attestation")
        attestation_signature = payload.get("installation_signature")
        if (
            not isinstance(capability, dict)
            or not isinstance(signature, str)
            or not isinstance(attestation, dict)
            or not isinstance(attestation_signature, str)
        ):
            raise CloudBackendError(
                CloudBackendErrorKind.UNKNOWN,
                "protected Nextcloud effect capability response is malformed",
                backend=self.backend_id,
            )
        return capability, signature, attestation, attestation_signature

    async def dispatch_protected_effect(
        self,
        intent: NextcloudEffectFenceIntent,
        *,
        body: bytes,
    ) -> httpx.Response:
        """Send one already-durable request to its exact signed target path."""

        self._ensure_ready()
        if (
            not isinstance(intent, NextcloudEffectFenceIntent)
            or self._protected_effect_client is None
            or intent.request.backend_instance_id != self._backend_instance_id
            or intent.request.config_sha256 != self._protected_effect_config_sha256
            or type(body) is not bytes
            or hashlib.sha256(body).hexdigest() != intent.request.body_sha256
        ):
            raise CloudBackendError(
                CloudBackendErrorKind.INVALID_REQUEST,
                "protected Nextcloud effect dispatch authority is malformed",
                backend=self.backend_id,
                retryable=False,
            )
        try:
            return await self._protected_effect_client.request(
                intent.request.method,
                intent.request.path,
                content=body,
                headers={
                    "Content-Type": "application/x-www-form-urlencoded",
                    _PROTECTED_EFFECT_INSTANCE_HEADER: (
                        intent.request.backend_instance_id
                    ),
                    _PROTECTED_EFFECT_AUTHORITY_HEADER: intent.request.canonical_json,
                    _PROTECTED_EFFECT_SIGNATURE_HEADER: intent.request_signature,
                },
            )
        except httpx.HTTPError as exc:
            raise self._map_http_error(exc) from exc

    @property
    def webdav_credentials(self) -> dict[str, str]:
        """Agent credentials for WebDAV access to Nextcloud folders: the
        agent-service app password once adopted, else its login password."""
        return {"username": self._agent_user, "password": self._agent_secret}

    @property
    def service_account_logins(self) -> frozenset[tuple[str, str]]:
        """``(host, username)`` of each account SRW itself signs in as (the
        admin and the agent account) on each host this installation is
        reached at, internal and public, lower-cased. A connector holding
        one holds SRW's own credential to a whole cloud home (main cloud
        slice 8 retires the ownerless ones)."""
        hosts = {urlsplit(url).hostname for url in (self._base_url, self._public_url)}
        users = {self._admin_user, self._agent_user}
        return frozenset(
            (host.lower(), user.casefold())
            for host in hosts
            if host
            for user in users
            if user
        )

    def cloud_sync_config(
        self, webdav_url: str, *, target_user_sub: Optional[str] = None
    ) -> Optional[dict[str, Any]]:
        """The agent's ``cloud_sync`` entry for one folder: basic auth as the
        agent-service account, or ``None`` without its credentials.

        Nextcloud has no token exchange, so ``target_user_sub`` changes
        nothing. Never logs the auth payload.
        """
        creds = self.webdav_credentials or {}
        if not creds.get("username") or not creds.get("password"):
            return None
        return {
            "backend": self.backend_id,
            "webdav_url": webdav_url,
            "auth": {
                "type": "basic",
                "username": creds["username"],
                "password": creds["password"],
            },
        }

    @staticmethod
    def legacy_folder_id(handle: ProjectFolderHandle) -> Optional[int]:
        """The pre-abstraction ``projects.nextcloud_folder_id``: the Group
        Folder id, while that column is still written."""
        try:
            return int(handle.native_id)
        except (TypeError, ValueError):
            return None

    @staticmethod
    def protected_lower_transport(row: dict[str, Any]) -> dict[str, Any]:
        """The provider half of a protected mount's read-only lower layer.

        Built from an active ``cloud_ro_mounts`` reader grant: rclone WebDAV
        as the per-mount reader account, never the agent-service account.
        The caller adds the overlay layout and the cache settings.
        """
        return {
            "backend": BACKEND_ID,
            "source": {
                "type": "webdav",
                "config": {
                    "url": row["webdav_url"],
                    "vendor": BACKEND_ID,
                    "user": row["reader_id"],
                },
            },
            "auth": {"type": "basic", "password": row["credentials"]},
        }

    def _project_folder_transport(
        self,
        handle: ProjectFolderHandle,
        subject: CloudMountSubject | None,
        access: str,
    ) -> tuple[Optional[str], dict[str, str]]:
        """A project's Group Folder as its per-folder grant's principal.

        ``subject`` carries the grant's principal and password; a reader is
        mounted read-only only, a writer read-write only (a read-only level
        is the reader's credential's doing, never a writer's behind an
        rclone flag). A project mount is never made as the
        service account, which can write every project folder: without a
        grant there is no mount (``NOT_SUPPORTED``). The one exception is
        End's reconstruction of a mount the old rule made that way
        (``legacy_service_account``), byte for byte as it was.
        """
        if subject is not None and subject.credential:
            principal = _FOLDER_PRINCIPAL_RE.fullmatch(str(subject.username or ""))
            kind = principal.group(1) if principal is not None else None
            if kind is None or kind != _FOLDER_KIND_FOR_ACCESS.get(access):
                raise CloudBackendError(
                    CloudBackendErrorKind.INVALID_REQUEST,
                    "a project mount's principal is not its per-folder grant's",
                    backend=self.backend_id,
                    retryable=False,
                )
            return (
                self.folder_grant_webdav_url(handle, str(subject.username)),
                {"username": str(subject.username), "password": subject.credential},
            )
        if subject is not None and subject.legacy_service_account:
            return self.get_project_folder_webdav_url(handle), self.webdav_credentials
        raise CloudBackendError(
            CloudBackendErrorKind.NOT_SUPPORTED,
            "no per-folder grant for this project folder",
            backend=self.backend_id,
            retryable=False,
        )

    async def build_rclone_mount_spec(
        self,
        *,
        handle: ProjectFolderHandle | SessionFolderHandle,
        mount_kind: str,
        target_path: str,
        access: str,
        subject: CloudMountSubject | None = None,
        prefer_public_url: bool = False,
    ) -> RcloneMountSpec:
        """Build an rclone WebDAV spec for a Nextcloud-backed cloud surface."""
        group_folder = False
        if isinstance(handle, SessionFolderHandle):
            webdav_url = self.get_session_folder_webdav_url(handle)
            creds = self.webdav_credentials
        else:
            if handle.vendor_meta.get("kind") == "user_home":
                # A user's own root: as the user's own account, with the app
                # password they granted (the user-root connector's), never
                # the service account. Without it there is no mount
                # (``NOT_SUPPORTED``). rclone's chunked uploads stay on: they
                # go through /dav/uploads/<uid>/, which it derives from this
                # URL.
                username = str(handle.vendor_meta.get("username") or "")
                webdav_url = (
                    self._dav_url(f"/remote.php/dav/files/{quote(username, safe='')}/")
                    if username
                    else None
                )
                creds = (
                    {"username": str(subject.username), "password": subject.credential}
                    if subject is not None and subject.credential and subject.username
                    else {}
                )
            else:
                webdav_url, creds = self._project_folder_transport(
                    handle, subject, access
                )
                group_folder = True

        # Cross-cluster VM runtimes can't reach the internal service URL; swap
        # to the public edge (no-op unless the URL is internal-prefixed). Mirror
        # of the OpenCloud path — see
        # knowledge-base/knowledge/issues/workspace_upgrade_drops_cloud_mount.md.
        # The public edge reaches the WebDAV root through its own path (the
        # single-origin gateway strips ``/cloud``), so the swap replaces the
        # whole internal WebDAV root, request root included, never just
        # ``base_url`` (that would double ``/cloud``).
        dav_base = f"{self._base_url}{self._dav_request_root}"
        if (
            prefer_public_url
            and webdav_url
            and self._public_url
            and webdav_url.startswith(dav_base)
        ):
            webdav_url = self._public_url + webdav_url[len(dav_base) :]

        if not webdav_url:
            raise CloudBackendError(
                CloudBackendErrorKind.INVALID_REQUEST,
                f"cannot build rclone mount for {mount_kind}: missing WebDAV URL",
                backend=self.backend_id,
            )
        if not creds.get("username") or not creds.get("password"):
            raise CloudBackendError(
                CloudBackendErrorKind.NOT_SUPPORTED,
                f"cannot build rclone mount for {mount_kind}: missing safe WebDAV credentials",
                backend=self.backend_id,
            )

        source_config = {
            "url": webdav_url,
            "vendor": "nextcloud",
            "user": creds["username"],
        }
        if group_folder:
            # rclone's nextcloud vendor uploads in chunks through
            # /dav/uploads/<user>/, which it derives from a /dav/files/<user>/
            # URL; a Group Folder's /dav/groupfolders/ URL has no such user
            # home, so rclone refuses to build the remote at all ("the
            # remote url looks incorrect"). Whole-file uploads work there.
            source_config["nextcloud_chunk_size"] = "0"
        return RcloneMountSpec(
            source_type="webdav",
            source_config=source_config,
            auth={"type": "basic", "password": creds["password"]},
            cache={
                "vfs_cache_mode": "full",
                "vfs_cache_max_size": "10G",
                "vfs_cache_max_age": "24h",
                "dir_cache_time": "5m",
                "poll_interval": "1m",
                "vfs_read_chunk_size": "16M",
                "vfs_read_chunk_size_limit": "128M",
                "hard_cache_limit": "20G",
            },
        )

    # ---------------------------------------------------------------- Lifecycle

    async def ensure_initialized(self) -> bool:
        """Verify Nextcloud is reachable and ``groupfolders`` is installed.

        Soft-failure semantics are preserved here: this method is called once
        at FastAPI startup and returns ``False`` when Nextcloud is not
        configured or unreachable, so the rest of the orchestrator can boot
        without the backend. After this, every other method raises
        ``CloudBackendError`` on hard failure.
        """
        if not self.is_configured:
            logger.info(
                "Nextcloud backend not configured "
                "(NEXTCLOUD_ADMIN_USER/PASSWORD not set)"
            )
            return False

        try:
            self._client = httpx.AsyncClient(
                base_url=self._base_url,
                auth=(self._admin_user, self._admin_password),
                # No cookie is ever stored or sent: Nextcloud's session
                # cookies are Secure and this client speaks in-cluster
                # http, so it would echo only ``cookie_test``, and that
                # makes Nextcloud mint a session token (an RSA key pair
                # and an ``oc_authtoken`` row) on every request.
                cookies=NoCookieJar(),
                headers={
                    "OCS-APIRequest": "true",
                    "User-Agent": "SuperhumanRemoteWorker/0.1 main-cloud-backend",
                },
                timeout=_CLIENT_TIMEOUT,
                limits=_CLIENT_LIMITS,
            )
            self._agent_client = self._build_agent_client()
            if self._protected_effect_url is not None:
                self._protected_effect_client = httpx.AsyncClient(
                    base_url=self._protected_effect_url,
                    auth=(self._admin_user, self._admin_password),
                    headers={
                        "OCS-APIRequest": "true",
                        "Accept": "application/json",
                        "User-Agent": (
                            "SuperhumanRemoteWorker/0.1 protected-effect-lane"
                        ),
                    },
                    timeout=httpx.Timeout(
                        connect=5.0,
                        read=65.0,
                        write=10.0,
                        pool=10.0,
                    ),
                    limits=httpx.Limits(
                        max_connections=4,
                        max_keepalive_connections=2,
                    ),
                )

            resp = await self._client.get("/status.php")
            resp.raise_for_status()
            try:
                status_payload = resp.json()
            except (TypeError, ValueError):
                status_payload = None
            remote_instance_id = (
                status_payload.get("instanceid")
                if isinstance(status_payload, dict)
                else None
            )
            legacy_installation_proof = None
            if isinstance(remote_instance_id, str) and remote_instance_id.strip():
                legacy_installation_proof = main_cloud_installation_proof_sha256(
                    backend_id=self.backend_id,
                    remote_identity=remote_instance_id,
                )

            resp = await self._client.get(
                "/index.php/apps/groupfolders/folders",
                params={"format": "json"},
            )
            if resp.status_code == 404:
                logger.warning(
                    "Nextcloud groupfolders app not installed — "
                    "cloud folder provisioning disabled"
                )
                await self._close_clients()
                return False
            resp.raise_for_status()

            self._assert_not_html(resp)  # OCS-APIRequest header sanity check

            # Detect Group Folders bug #4127 — a corrupted root_id crashes
            # the app. If we can parse the response as JSON without error,
            # the app is healthy; otherwise log a clear recovery hint.
            try:
                resp.json()
            except ValueError as e:
                logger.error(
                    "Nextcloud groupfolders endpoint returned non-JSON — "
                    "possible root_id corruption (bug groupfolders#4127). "
                    "Recovery: check `oc_filecache` / `oc_group_folders` "
                    "integrity. Error: %s",
                    e,
                )
                await self._close_clients()
                return False

            await self._discover_dav_roots()

            installation_proof = legacy_installation_proof
            if installation_proof is None and self._protected_effect_url is None:
                # Stock Nextcloud's status.php never had ``instanceid``, and
                # only the bundled server has the lane below; without a second
                # source an external Nextcloud never gets a proof.
                cookie_instance_id = await self._instance_id_from_login_page()
                if cookie_instance_id is not None:
                    installation_proof = main_cloud_installation_proof_sha256(
                        backend_id=self.backend_id,
                        remote_identity=cookie_instance_id,
                    )
            if self._protected_effect_url is not None:
                attestation_instance_id = (
                    self._backend_instance_id or self._attestation_backend_instance_id
                )
                if attestation_instance_id is None:
                    raise RuntimeError(
                        "protected Nextcloud installation attestation has no "
                        "proposed backend instance"
                    )
                client_before = datetime.now(timezone.utc)
                (
                    capability,
                    capability_signature,
                    installation_attestation,
                    installation_signature,
                ) = await self._request_protected_effect_capability(
                    attestation_instance_id
                )
                client_after = datetime.now(timezone.utc)
                signed_proof = adopt_protected_effect_installation_attestation(
                    capability,
                    capability_signature=capability_signature,
                    attestation_binding=installation_attestation,
                    attestation_signature=installation_signature,
                    key=self._protected_effect_hmac_key,
                    client_before=client_before,
                    client_after=client_after,
                    expected_backend_instance_id=attestation_instance_id,
                    expected_config_sha256=self._protected_effect_config_sha256,
                )
                if signed_proof is None:
                    raise RuntimeError(
                        "protected Nextcloud installation attestation is invalid"
                    )
                if (
                    legacy_installation_proof is not None
                    and signed_proof != legacy_installation_proof
                ):
                    raise RuntimeError(
                        "protected Nextcloud installation proofs disagree"
                    )
                installation_proof = signed_proof

            self._installation_proof_sha256 = installation_proof
            if installation_proof is None:
                logger.warning(
                    "Nextcloud exposes no stable installation identity "
                    "(status.php names no instanceid and %s set no session "
                    "cookie named after one); main-cloud authority remains "
                    "unavailable",
                    _INSTANCE_ID_COOKIE_PATH,
                )

            self._initialized = True
            logger.info("Nextcloud backend initialized (groupfolders available)")
            return True
        except Exception as e:
            logger.warning(f"Nextcloud backend init failed: {e}")
            await self._close_clients()
            return False

    async def _instance_id_from_login_page(self) -> Optional[str]:
        """The instance id from the session cookie of one unauthenticated
        ``GET /index.php/login``, or ``None``.

        Nextcloud starts a session for every request but ``status.php`` and
        names the cookie after its instance id, the same value ``occ
        config:system:get instanceid`` prints, so it is as stable an
        installation identity as the ``status.php`` field this proof was
        built for. No credentials are sent (a basic-auth request would log
        in and mint a session token), no redirect is followed (an OIDC
        auto-redirect would leave Nextcloud), and the client stores no
        cookie: only this response's ``Set-Cookie`` headers are read.
        """
        assert self._client is not None
        try:
            resp = await self._client.get(
                _INSTANCE_ID_COOKIE_PATH, auth=None, follow_redirects=False
            )
        except httpx.HTTPError as exc:
            logger.warning(
                "Nextcloud %s could not be read for the installation identity (%s)",
                _INSTANCE_ID_COOKIE_PATH,
                type(exc).__name__,
            )
            return None
        return instance_id_from_session_cookies(resp.headers.get_list("set-cookie"))

    def _build_agent_client(
        self, transport: Optional[httpx.AsyncBaseTransport] = None
    ) -> httpx.AsyncClient:
        """agent-service's shared client: the admin client's pool and
        timeouts, no cookie (as ``_client``), and ``agent_service_auth``,
        which signs every request with agent-service's current secret and
        re-sends it once after a 401 that brought a newer one."""
        return httpx.AsyncClient(
            base_url=self._base_url,
            auth=self.agent_service_auth(),
            cookies=NoCookieJar(),
            headers={
                "OCS-APIRequest": "true",
                "User-Agent": AGENT_CLIENT_USER_AGENT,
            },
            timeout=_CLIENT_TIMEOUT,
            limits=_CLIENT_LIMITS,
            transport=transport,
        )

    async def _close_clients(self) -> None:
        """Close the admin, agent-service and protected-effect clients, each
        whatever the others do; the first failure is raised after."""
        clients = (self._client, self._agent_client, self._protected_effect_client)
        self._client = self._agent_client = self._protected_effect_client = None
        error: Optional[Exception] = None
        for client in clients:
            if client is None:
                continue
            try:
                await client.aclose()
            except Exception as exc:
                error = error or exc
        if error is not None:
            raise error

    async def close(self) -> None:
        try:
            await self._close_clients()
        finally:
            self._initialized = False

    async def health_check(self) -> HealthStatus:
        if not self._initialized or self._client is None:
            return HealthStatus(ok=False, latency_ms=0.0, detail="not initialized")
        try:
            start = time.monotonic()
            resp = await self._client.get("/status.php")
            elapsed_ms = (time.monotonic() - start) * 1000
            return HealthStatus(
                ok=resp.status_code == 200,
                latency_ms=elapsed_ms,
                detail=f"status={resp.status_code}",
            )
        except Exception as e:
            return HealthStatus(ok=False, latency_ms=0.0, detail=str(e))

    async def background_jobs_status(self) -> Optional[dict[str, Any]]:
        """Background-job (cron) health for the admin Main cloud page (D13).

        Reads ``core/backgroundjobs_mode`` and ``core/lastcron`` through the
        provisioning API's app config, as admin. ``cron.php`` stores
        ``lastcron`` (unix seconds) at the end of every run; it is empty
        before the first. An unset mode is Nextcloud's own default, ``ajax``.
        ``stale``: the mode is ``cron`` and no run finished in the last 15
        minutes (the chart's cron container runs every 5), or none ever did.
        ``None`` on any failure: the page reports, it never gates.
        """
        if not self._initialized or self._client is None:
            return None
        try:
            values: dict[str, str] = {}
            for key in ("backgroundjobs_mode", "lastcron"):
                resp = await self._client.get(
                    "/ocs/v2.php/apps/provisioning_api/api/v1/config/apps/core/" + key,
                    params={"format": "json"},
                )
                if resp.status_code != 200:
                    return None
                ocs = resp.json().get("ocs") or {}
                if (ocs.get("meta") or {}).get("statuscode") != 200:
                    return None
                data = ocs.get("data")
                if not isinstance(data, dict):
                    return None
                value = data.get("data")
                values[key] = str(value if value is not None else "").strip()
            mode: Optional[str] = values["backgroundjobs_mode"] or "ajax"
            if mode not in ("cron", "ajax", "webcron", "none"):
                mode = None
            lastcron = values["lastcron"]
            last_run = int(lastcron) if lastcron.isdigit() else 0
            last_run_at = (
                datetime.fromtimestamp(last_run, timezone.utc) if last_run > 0 else None
            )
            return {
                "mode": mode,
                "last_run_at": last_run_at.isoformat() if last_run_at else None,
                "stale": mode == "cron"
                and (last_run_at is None or time.time() - last_run > 15 * 60),
            }
        except Exception:
            logger.debug("Nextcloud background job status unreadable", exc_info=True)
            return None

    # ------------------------------------------------------------------ Identity

    @instrument_backend_op("resolve_user_identity")
    async def resolve_user_identity(
        self, email: Optional[str], display_name: Optional[str]
    ) -> Optional[UserId]:
        """Resolve an SSO user to the backend's Nextcloud username.

        Phase 1.5 switches from the legacy two-pass (exact-ID + search) to
        a single ``/users/details?search=`` call with a client-side exact
        match on the email field. Rationale: ``/users/details`` returns
        the full user objects with ``email`` / ``displayname`` fields,
        which lets us disambiguate without trusting a ``len == 1``
        heuristic. Returns ``None`` when no user matches — that is a
        valid state (user hasn't logged in via OIDC yet), not an error.
        """
        self._ensure_ready()
        candidates = [c for c in (email, display_name) if c]
        if not candidates:
            return None
        try:
            for query in candidates:
                resp = await self._client.get(
                    "/ocs/v2.php/cloud/users/details",
                    params={"format": "json", "search": query},
                )
                if resp.status_code != 200:
                    continue
                self._assert_not_html(resp)
                data = resp.json()
                users_obj = data.get("ocs", {}).get("data", {}).get("users", {})
                # /users/details returns a dict keyed by user-id; /users returns a list.
                user_records: list[tuple[str, dict[str, Any]]] = []
                if isinstance(users_obj, dict):
                    user_records = list(users_obj.items())
                elif isinstance(users_obj, list):
                    # Fallback for servers that return the simpler list shape
                    for uid in users_obj:
                        user_records.append((str(uid), {}))
                # Exact-match pass: prefer email match, then display_name match.
                # An account without an email address carries ``"email": null``.
                if email:
                    for uid, rec in user_records:
                        if (rec.get("email") or "").lower() == email.lower():
                            return UserId(uid)
                if display_name:
                    for uid, rec in user_records:
                        if (
                            rec.get("displayname") or ""
                        ).lower() == display_name.lower():
                            return UserId(uid)
                # Last resort: if the search returned exactly one row, trust it
                if len(user_records) == 1:
                    return UserId(user_records[0][0])
        except CloudBackendError:
            raise
        except httpx.HTTPError as e:
            raise self._map_http_error(e) from e
        return None

    @instrument_backend_op("ensure_user")
    async def ensure_user(
        self,
        *,
        sub: str,
        issuer: str,
        email: Optional[str],
        display_name: Optional[str],
        preferred_username: Optional[str] = None,
    ) -> Optional[UserId]:
        """Find the user's Nextcloud account, or create the one their first
        SSO login would create.

        The search (``resolve_user_identity``) comes first. With nobody
        found, user_oidc's admin API (``POST
        /ocs/v2.php/apps/user_oidc/api/v1/user``) creates the account the way
        a login does (``UserMapper::getOrCreate``): its uid derives from the
        provider and the claim the provider's uid mapping names, which the
        chart sets to ``preferred_username``. The user's first login then
        signs into this account, and SRW can put them into their project
        groups before that.

        Creating also copies Nextcloud's skeleton files into the home, over
        any copies already there. So an account that exists under the login's
        uid but that the search missed (it has no email yet) is returned as it
        is, never created again.

        Returns ``None``, with a warning, when SRW cannot tell which account
        the login would use: it has no ``preferred_username`` for the user (a
        row from before it was recorded; their next SRW sign-in records it),
        or no single user_oidc provider is registered the way the chart
        registers Keycloak. A refused request raises.
        """
        found = await self.resolve_user_identity(email, display_name)
        if found:
            return found
        if not preferred_username:
            logger.warning(
                "Nextcloud: SSO user %s has no account and none was created: "
                "SRW has no preferred_username for them yet (their next SRW "
                "sign-in records it)",
                sub,
            )
            return None
        provider_id = await self._account_provider_id()
        if provider_id is None:
            return None
        login_uid = hashlib.sha256(
            f"{provider_id}_0_{preferred_username}".encode()
        ).hexdigest()
        form = {"providerId": str(provider_id), "userId": preferred_username}
        if display_name:
            form["displayName"] = display_name
        if email:
            form["email"] = email
        try:
            resp = await self._client.get(
                f"/ocs/v2.php/cloud/users/{login_uid}", params={"format": "json"}
            )
            if resp.status_code != 404:
                resp.raise_for_status()
                self._assert_not_html(resp)
                return UserId(login_uid)
            resp = await self._client.post(
                _USER_OIDC_CREATE_USER_PATH, params={"format": "json"}, data=form
            )
            resp.raise_for_status()
            self._assert_not_html(resp)
            created = str(resp.json()["ocs"]["data"]["user_id"])
        except CloudBackendError:
            raise
        except httpx.HTTPError as e:
            raise self._map_http_error(e) from e
        except (KeyError, TypeError, ValueError) as e:
            raise CloudBackendError(
                CloudBackendErrorKind.UNKNOWN,
                f"user_oidc's create-user answer has no user_id: {e}",
                backend=self.backend_id,
            ) from e
        if created != login_uid:
            logger.warning(
                "Nextcloud: user_oidc created account %s for SSO user %s, not "
                "%s as SRW derived it; an existing account it misses could "
                "get the skeleton files again",
                created,
                sub,
                login_uid,
            )
        logger.info(
            "Nextcloud: created account %s for SSO user %s ahead of their first login",
            created,
            sub,
        )
        return UserId(created)

    async def _account_provider_id(self) -> Optional[int]:
        """The id of the user_oidc provider ``ensure_user`` creates accounts for.

        It is the one provider that takes the uid from ``preferred_username``
        and hashes it (unique uids), as the chart registers Keycloak. Its id is
        read from user_oidc's settings rather than assumed, and remembered
        once found. ``None``, with a warning, for any other setup: SRW could
        not tell which account a login there signs into.
        """
        if self._account_provider_id_found is not None:
            return self._account_provider_id_found
        keys = await self._user_oidc_config()
        keys = [str(key) for key in keys] if isinstance(keys, list) else []
        providers = [
            int(match.group(1))
            for key in keys
            if (match := _USER_OIDC_MAPPING_UID_RE.match(key))
        ]
        providers = [
            provider_id
            for provider_id in providers
            if await self._user_oidc_config(f"provider-{provider_id}-mappingUid")
            == "preferred_username"
        ]
        if len(providers) != 1:
            logger.warning(
                "Nextcloud: SRW creates no accounts ahead of a first login: "
                "%d user_oidc providers take the uid from preferred_username, "
                "not exactly one",
                len(providers),
            )
            return None
        provider_id = providers[0]
        unique_uid = f"provider-{provider_id}-uniqueUid"
        # user_oidc reads an unset uniqueUid as on.
        if unique_uid in keys and await self._user_oidc_config(unique_uid) != "1":
            logger.warning(
                "Nextcloud: SRW creates no accounts ahead of a first login: "
                "user_oidc provider %d does not hash its uids (the chart "
                "registers Keycloak with unique-uid=1)",
                provider_id,
            )
            return None
        self._account_provider_id_found = provider_id
        return provider_id

    async def _user_oidc_config(self, key: str = "") -> Any:
        """One user_oidc setting, or with no ``key`` the list of their keys."""
        self._ensure_ready()
        path = f"{_USER_OIDC_CONFIG_PATH}/{key}" if key else _USER_OIDC_CONFIG_PATH
        try:
            resp = await self._client.get(path, params={"format": "json"})
            resp.raise_for_status()
            self._assert_not_html(resp)
            return resp.json()["ocs"]["data"]["data"]
        except CloudBackendError:
            raise
        except httpx.HTTPError as e:
            raise self._map_http_error(e) from e
        except (KeyError, TypeError, ValueError) as e:
            raise CloudBackendError(
                CloudBackendErrorKind.UNKNOWN,
                f"user_oidc setting {key or '(list)'} unreadable: {e}",
                backend=self.backend_id,
            ) from e

    def get_default_home_browser_url(self) -> Optional[str]:
        """Generic Nextcloud Files app URL (user-agnostic)."""
        return f"{self._public_url}/apps/files/"

    async def get_user_home(self, user_id: UserId) -> Optional[UserHome]:
        """Build URL triple for the user's Nextcloud home directory.

        Pure URL construction — no HTTP call. The ``user_id`` is treated
        as the Nextcloud username.
        """
        if not self._initialized:
            return None
        username = str(user_id)
        webdav_url = self._dav_url(f"/remote.php/dav/files/{username}/")
        browser_url = f"{self._public_url}/apps/files/"
        handle = ProjectFolderHandle(
            backend=self.backend_id,
            native_id=f"home:{username}",
            vendor_meta={"kind": "user_home", "username": username},
        )
        return UserHome(handle=handle, browser_url=browser_url, webdav_url=webdav_url)

    # -------------------------------------------------------------------- Groups

    @instrument_backend_op("ensure_group")
    async def ensure_group(self, group_id: GroupId) -> None:
        """Create a Nextcloud group if it doesn't exist (idempotent)."""
        self._ensure_ready()
        try:
            resp = await self._client.post(
                "/ocs/v2.php/cloud/groups",
                params={"format": "json"},
                data={"groupid": str(group_id)},
            )
            # 200 = created. 400 may mean "already exists" (OCS code 102) —
            # we accept 400 as success after a sanity peek at the envelope.
            if resp.status_code == 200:
                return
            if resp.status_code == 400:
                try:
                    ocs_code = (
                        resp.json().get("ocs", {}).get("meta", {}).get("statuscode")
                    )
                except ValueError:
                    ocs_code = None
                if ocs_code in (None, 102, 104):
                    return  # legacy semantics: treat 400 as already-exists
            resp.raise_for_status()
        except CloudBackendError:
            raise
        except httpx.HTTPError as e:
            raise self._map_http_error(e) from e

    @instrument_backend_op("add_user_to_group")
    async def add_user_to_group(self, user_id: UserId, group_id: GroupId) -> None:
        self._ensure_ready()
        try:
            resp = await self._client.post(
                f"/ocs/v2.php/cloud/users/{user_id}/groups",
                params={"format": "json"},
                data={"groupid": str(group_id)},
            )
            resp.raise_for_status()
            logger.debug(f"Added user '{user_id}' to Nextcloud group '{group_id}'")
        except httpx.HTTPError as e:
            raise self._map_http_error(e) from e

    @instrument_backend_op("remove_user_from_group")
    async def remove_user_from_group(self, user_id: UserId, group_id: GroupId) -> None:
        self._ensure_ready()
        try:
            # httpx's delete() convenience method rejects a request body, so the
            # groupid must go through request("DELETE", ..., data=...).
            resp = await self._client.request(
                "DELETE",
                f"/ocs/v2.php/cloud/users/{user_id}/groups",
                params={"format": "json"},
                data={"groupid": str(group_id)},
            )
            resp.raise_for_status()
            logger.debug(f"Removed user '{user_id}' from Nextcloud group '{group_id}'")
        except httpx.HTTPError as e:
            raise self._map_http_error(e) from e

    # ------------------------------------------------------------- Project folders

    @instrument_backend_op("ensure_project_folder")
    async def ensure_project_folder(
        self,
        *,
        project_name: str,
        group_id: GroupId,
        project_id: Optional[str] = None,
    ) -> ProjectFolderHandle:
        """Create a Group Folder and grant project + srw-agents access.

        The folder is mounted at the project's name or, when a Group Folder
        is mounted there already, at the name plus four hex characters of
        the project's id (``Marketing (a1b2)``), the same on every retry.
        Groupfolders 20+ (Nextcloud 32) refuses a second folder at one
        mount point. A folder found at either name is never adopted, whoever
        made it: only the handle stored on the project row says which folder
        is the project's. With both names taken the create is refused
        (``ALREADY_EXISTS``).

        The handle keeps the mount point the server answers with (it trims
        the name); every DAV path is built from it. A folder whose grants
        fail is removed again, so a retry gets the name this one had.
        """
        self._ensure_ready()
        requested = project_name.strip()
        suffixed = f"{requested} ({self._mount_point_suffix(project_id or group_id)})"
        try:
            taken = await self._group_folder_mount_points()
            for mountpoint in (requested, suffixed):
                if mountpoint.casefold() in taken:
                    continue
                resp = await self._client.post(
                    "/index.php/apps/groupfolders/folders",
                    params={"format": "json"},
                    data={"mountpoint": mountpoint},
                )
                try:
                    data = self._groupfolders_data(resp, op="create group folder")
                except CloudBackendError as e:
                    # Groupfolders 20+ answers OCS 400 for a mount point
                    # another create took meanwhile: then try the next name.
                    if e.kind is not CloudBackendErrorKind.INVALID_REQUEST:
                        raise
                    taken = await self._group_folder_mount_points()
                    if mountpoint.casefold() not in taken:
                        raise
                    continue
                break
            else:
                raise CloudBackendError(
                    CloudBackendErrorKind.ALREADY_EXISTS,
                    f"Group Folders exist at both {requested!r} and {suffixed!r}",
                    backend=self.backend_id,
                    retryable=False,
                )
            folder_id = data.get("id") if isinstance(data, dict) else None
            if not folder_id:
                raise CloudBackendError(
                    CloudBackendErrorKind.UNKNOWN,
                    "Group folder creation returned no id",
                    backend=self.backend_id,
                    raw={"data": data},
                )
            folder_id = int(folder_id)
            mountpoint = str(data.get("mount_point") or mountpoint)

            try:
                await self._grant_group_access(
                    folder_id, str(group_id), _ALL_PERMISSIONS
                )
                await self._grant_group_access(
                    folder_id, "srw-agents", _ALL_PERMISSIONS
                )
            except (CloudBackendError, httpx.HTTPError):
                await self._discard_group_folder(folder_id)
                raise

            logger.info(
                f"Created Nextcloud Group Folder '{mountpoint}' "
                f"(id={folder_id}) for group '{group_id}'"
            )
            return ProjectFolderHandle(
                backend=self.backend_id,
                native_id=str(folder_id),
                vendor_meta={"mountpoint": mountpoint},
            )
        except CloudBackendError:
            raise
        except httpx.HTTPError as e:
            raise self._map_http_error(e) from e

    @staticmethod
    def _mount_point_suffix(identity: str) -> str:
        """Four hex characters naming a project in a colliding mount point:
        its id's first four (as SRW names its connectors by the first
        eight), or a hash's for an identity that is no UUID."""
        hex_id = str(identity).replace("-", "").lower()
        if re.fullmatch(r"[0-9a-f]{32}", hex_id) is None:
            hex_id = hashlib.sha256(str(identity).encode()).hexdigest()
        return hex_id[:4]

    async def _group_folder_mount_points(self) -> set[str]:
        """Every Group Folder's mount point, casefolded.

        Groupfolders compares mount points as the database does (exactly on
        Postgres and SQLite, case-blind on MySQL), and a desktop client on a
        case-blind disk cannot hold two folders that differ only in case,
        so SRW treats a case variant as taken.
        """
        resp = await self._client.get(
            "/index.php/apps/groupfolders/folders",
            params={"format": "json"},
        )
        data = self._groupfolders_data(resp, op="list group folders")
        # Keyed by folder id; PHP encodes an installation with none as [].
        folders = data.values() if isinstance(data, dict) else data or []
        return {
            str(folder["mount_point"]).strip().casefold()
            for folder in folders
            if isinstance(folder, dict) and folder.get("mount_point")
        }

    async def _discard_group_folder(self, folder_id: int) -> None:
        """Remove a Group Folder this call created and could not grant.
        Best effort: a failure is logged, the grant's error is the one
        raised."""
        try:
            resp = await self._client.delete(
                f"/index.php/apps/groupfolders/folders/{folder_id}",
                params={"format": "json"},
            )
            self._groupfolders_data(resp, op="remove ungranted group folder")
        except (CloudBackendError, httpx.HTTPError) as e:
            logger.warning(
                "Group Folder id=%s was created but not granted, and could not "
                "be removed (%s); it needs manual cleanup",
                folder_id,
                e,
            )

    @instrument_backend_op("delete_project_folder")
    async def delete_project_folder(
        self, handle: ProjectFolderHandle, *, if_exists: bool = True
    ) -> None:
        self._ensure_ready()
        try:
            folder_id = int(handle.native_id)
        except (ValueError, TypeError) as e:
            raise CloudBackendError(
                CloudBackendErrorKind.INVALID_REQUEST,
                f"non-integer folder native_id: {handle.native_id!r}",
                backend=self.backend_id,
            ) from e
        try:
            resp = await self._client.delete(
                f"/index.php/apps/groupfolders/folders/{folder_id}",
                params={"format": "json"},
            )
            # OCS v1: a folder that is gone is HTTP 200 + OCS 404.
            if resp.status_code == 404 or self._ocs_statuscode(resp) == 404:
                if if_exists:
                    logger.debug(f"Group Folder id={folder_id} already gone")
                    return
                raise CloudBackendError(
                    CloudBackendErrorKind.NOT_FOUND,
                    f"Group Folder id={folder_id} not found",
                    backend=self.backend_id,
                    status_code=404,
                )
            self._groupfolders_data(resp, op=f"delete group folder {folder_id}")
            logger.info(f"Deleted Nextcloud Group Folder id={folder_id}")
        except CloudBackendError:
            raise
        except httpx.HTTPError as e:
            raise self._map_http_error(e) from e

    @instrument_backend_op("refresh_project_folder_access")
    async def refresh_project_folder_access(
        self, handle: ProjectFolderHandle, group_id: GroupId
    ) -> None:
        """Workaround for Nextcloud server#57445.

        Removes and re-adds the group on the folder to force share
        propagation to new group members. No-op on non-Nextcloud backends.
        """
        self._ensure_ready()
        try:
            folder_id = int(handle.native_id)
        except (ValueError, TypeError) as e:
            raise CloudBackendError(
                CloudBackendErrorKind.INVALID_REQUEST,
                f"non-integer folder native_id: {handle.native_id!r}",
                backend=self.backend_id,
            ) from e
        try:
            await self._client.delete(
                f"/index.php/apps/groupfolders/folders/{folder_id}/groups/{group_id}",
                params={"format": "json"},
            )
            await self._grant_group_access(folder_id, str(group_id), _ALL_PERMISSIONS)
            logger.debug(
                f"Refreshed group folder access: folder={folder_id}, group={group_id}"
            )
        except httpx.HTTPError as e:
            raise self._map_http_error(e) from e

    def get_project_folder_browser_url(
        self, handle: ProjectFolderHandle
    ) -> Optional[str]:
        """Browser deep-link to a Group Folder in Nextcloud."""
        mountpoint = handle.vendor_meta.get("mountpoint")
        if not mountpoint:
            return None
        return f"{self._public_url}/apps/files/?dir=/{quote(mountpoint)}"

    def get_project_folder_webdav_url(
        self, handle: ProjectFolderHandle
    ) -> Optional[str]:
        """Internal WebDAV URL for agent access to a Group Folder."""
        mountpoint = handle.vendor_meta.get("mountpoint")
        if not mountpoint:
            return None
        return self._dav_url(
            f"/remote.php/dav/groupfolders/{self._agent_user}/{mountpoint}/"
        )

    def _groupfolder_dav_base(self, handle: ProjectFolderHandle) -> str:
        """WebDAV request path (no trailing slash) for a Group Folder's
        bytes, under the discovered request root (``_dav_path``)."""
        return self._dav_path(self._groupfolder_dav_rest(handle))

    def _groupfolder_href_prefix(self, handle: ProjectFolderHandle) -> str:
        """The prefix (with trailing slash) every href of a walk of this
        Group Folder carries: under the discovered href root, which is not
        the request path when Nextcloud writes a webroot into its hrefs."""
        return f"{self._dav_href_prefix(self._groupfolder_dav_rest(handle))}/"

    def _groupfolder_dav_rest(self, handle: ProjectFolderHandle) -> str:
        """``/remote.php/dav/groupfolders/...`` path of a Group Folder.

        ``agent-service`` is a member of ``srw-agents``, which has access to
        every project Group Folder, so it reaches the folder's contents via
        the groupfolders DAV endpoint keyed by mountpoint — the same path
        ``get_project_folder_webdav_url`` exposes to agents. The mountpoint
        lives in the handle's ``vendor_meta`` (stamped at create time by
        ``ensure_project_folder``).
        """
        mountpoint = handle.vendor_meta.get("mountpoint")
        if not mountpoint:
            raise CloudBackendError(
                CloudBackendErrorKind.INVALID_REQUEST,
                "project folder handle has no mountpoint "
                f"(native_id={handle.native_id!r})",
                backend=self.backend_id,
                retryable=False,
            )
        return (
            f"/remote.php/dav/groupfolders/{self._agent_user}/"
            f"{quote(mountpoint, safe='')}"
        )

    async def list_project_folder(
        self,
        handle: ProjectFolderHandle,
        *,
        subpath: str = "",
    ) -> list[ProjectFolderEntry]:
        """Recursive enumeration of a Group Folder via repeated ``Depth: 1``
        PROPFIND.

        sabre/dav disables ``Depth: infinity`` by default, so — like the
        OpenCloud backend — we walk the tree breadth-first, one ``Depth: 1``
        PROPFIND per directory. Returns every descendant (files +
        directories); order is breadth-first.
        """
        self._ensure_ready()
        base_path = self._groupfolder_dav_base(handle)
        # Strip this prefix off every href so callers get paths relative to
        # the folder root. It is the href root's, not the request path's: a
        # webroot Nextcloud writes into its hrefs is in it.
        href_prefix = self._groupfolder_href_prefix(handle)

        all_entries: list[ProjectFolderEntry] = []
        # Breadth-first queue of subpaths to expand. Empty string = root.
        queue: list[str] = [subpath.strip("/")]
        seen: set[str] = set()
        while queue:
            current = queue.pop(0)
            if current in seen:
                continue
            seen.add(current)
            safe_sub = quote(current, safe="/")
            url_path = f"{base_path}/{safe_sub}" if safe_sub else base_path
            # Pass self_path=current so the subdir's own self-entry is dropped
            # by the parser (it was already emitted as a child of its parent);
            # without it, every subdirectory is counted twice (design §11.5).
            entries = await self._propfind_depth_one(
                url_path, href_prefix, self_path=current
            )
            for entry in entries:
                all_entries.append(entry)
                if entry.is_dir and entry.path not in seen:
                    queue.append(entry.path)
        return all_entries

    async def _propfind_depth_one(
        self, url_path: str, href_prefix: str, *, self_path: str = ""
    ) -> list[ProjectFolderEntry]:
        """Single ``Depth: 1`` PROPFIND that returns one folder's children.

        Sent with no body — sabre/dav returns the standard live properties
        (``resourcetype``, ``getcontentlength``, ``getetag``,
        ``getcontenttype``) by default, which is what
        ``parse_propfind_entries`` reads.
        """
        try:
            resp = await self._agent_client.request(
                "PROPFIND",
                url_path,
                headers={"Depth": "1"},
            )
        except httpx.HTTPError as e:
            raise self._map_http_error(e) from e
        if resp.status_code == 404:
            raise CloudBackendError(
                CloudBackendErrorKind.NOT_FOUND,
                f"path {url_path} not found",
                backend=self.backend_id,
                status_code=404,
            )
        if resp.status_code != 207:
            raise CloudBackendError(
                CloudBackendErrorKind.UNKNOWN,
                f"unexpected PROPFIND status {resp.status_code} for {url_path}",
                backend=self.backend_id,
                status_code=resp.status_code,
                retryable=resp.status_code == 429 or resp.status_code >= 500,
                raw={"body": resp.text[:500]},
            )
        self._raise_on_foreign_hrefs(resp.text, href_prefix, url_path)
        return parse_propfind_entries(
            resp.text, href_prefix=href_prefix, self_path=self_path
        )

    def _raise_on_foreign_hrefs(
        self, xml: str, href_prefix: str, url_path: str
    ) -> None:
        """Refuse a listing whose hrefs all lie outside the expected root.

        Dropping them would read as an empty folder: a job then copies
        nothing and the outside-edit check compares nothing, so write-back
        overwrites unseen files. A correct server always returns the walked
        collection's own entry under the prefix.
        """
        if hrefs_outside_prefix(xml, href_prefix=href_prefix):
            raise CloudBackendError(
                CloudBackendErrorKind.UNKNOWN,
                f"PROPFIND hrefs for {url_path} do not start with the expected "
                f"WebDAV root {href_prefix!r}; Nextcloud's webroot does not "
                "match the one discovered at initialization",
                backend=self.backend_id,
                retryable=False,
            )

    async def _propfind_at_depth(
        self, url_path: str, href_prefix: str, *, depth: str, self_path: str = ""
    ) -> list[ProjectFolderEntry]:
        """PROPFIND at an explicit Depth. ``depth="infinity"`` powers the
        one-shot etag baseline; a non-207 (e.g. sabre's 400/403 on infinity)
        or a transport error raises ``PropfindError`` so the caller falls back
        to a Depth:1 BFS (design §11.5)."""
        try:
            resp = await self._agent_client.request(
                "PROPFIND",
                url_path,
                headers={"Depth": depth},
            )
        except httpx.HTTPError as e:
            raise PropfindError(str(e)) from e
        if resp.status_code != 207:
            raise PropfindError(
                f"PROPFIND Depth:{depth} returned {resp.status_code} for {url_path}"
            )
        self._raise_on_foreign_hrefs(resp.text, href_prefix, url_path)
        return parse_propfind_entries(
            resp.text, href_prefix=href_prefix, self_path=self_path
        )

    async def capture_etag_baseline(
        self, handle: ProjectFolderHandle
    ) -> dict[str, str]:
        """Mount-time ``{path: etag}`` baseline for the conflict gate — one
        ``Depth: infinity`` PROPFIND when the server allows it, else a bounded
        Depth:1 BFS (design §3.4, §11.5)."""
        self._ensure_ready()
        base_path = self._groupfolder_dav_base(handle)
        href_prefix = self._groupfolder_href_prefix(handle)

        async def list_tree() -> list[ProjectFolderEntry]:
            return await self._propfind_at_depth(
                base_path, href_prefix, depth="infinity"
            )

        async def list_children(sub: str) -> list[ProjectFolderEntry]:
            safe_sub = quote(sub, safe="/")
            url_path = f"{base_path}/{safe_sub}" if safe_sub else base_path
            return await self._propfind_at_depth(
                url_path, href_prefix, depth="1", self_path=sub
            )

        return await capture_etag_baseline(
            root_subpath="", list_children=list_children, list_tree=list_tree
        )

    @instrument_backend_op("get_project_folder_file_bytes")
    async def get_project_folder_file_bytes(
        self,
        handle: ProjectFolderHandle,
        *,
        path: str,
    ) -> bytes:
        """GET one file out of a Group Folder."""
        self._ensure_ready()
        base_path = self._groupfolder_dav_base(handle)
        rel = path.lstrip("/")
        if not rel:
            raise CloudBackendError(
                CloudBackendErrorKind.INVALID_REQUEST,
                "get_project_folder_file_bytes: path must be non-empty",
                backend=self.backend_id,
                retryable=False,
            )
        url = f"{base_path}/{quote(rel, safe='/')}"
        try:
            resp = await self._agent_client.get(url)
        except httpx.HTTPError as e:
            raise self._map_http_error(e) from e
        if resp.status_code == 404:
            raise CloudBackendError(
                CloudBackendErrorKind.NOT_FOUND,
                f"file {path!r} not found in group folder {handle.native_id}",
                backend=self.backend_id,
                status_code=404,
            )
        if resp.status_code != 200:
            raise CloudBackendError(
                CloudBackendErrorKind.UNKNOWN,
                f"GET file {path!r}: unexpected status {resp.status_code}",
                backend=self.backend_id,
                status_code=resp.status_code,
                retryable=resp.status_code == 429 or resp.status_code >= 500,
            )
        return resp.content

    @instrument_backend_op("put_project_folder_file_bytes")
    async def put_project_folder_file_bytes(
        self,
        handle: ProjectFolderHandle,
        *,
        path: str,
        content: bytes,
        content_type: Optional[str] = None,
    ) -> None:
        """PUT one file into a Group Folder, creating missing parents.

        Same PUT-first idiom as ``put_session_file``. Used by the Mode A
        accept flow to write the agent's accepted edits back to the cloud
        folder.
        """
        self._ensure_ready()
        base_path = self._groupfolder_dav_base(handle)
        rel = path.strip("/")
        if not rel:
            raise CloudBackendError(
                CloudBackendErrorKind.INVALID_REQUEST,
                "put_project_folder_file_bytes: path must be non-empty",
                backend=self.backend_id,
                retryable=False,
            )
        try:
            await self._put_creating_parents(
                base_path, rel.split("/"), content=content, content_type=content_type
            )
        except httpx.HTTPError as e:
            raise self._map_http_error(e) from e

    @instrument_backend_op("delete_project_folder_file")
    async def delete_project_folder_file(
        self,
        handle: ProjectFolderHandle,
        *,
        path: str,
        if_exists: bool = True,
    ) -> None:
        """DELETE one file from a Group Folder."""
        self._ensure_ready()
        base_path = self._groupfolder_dav_base(handle)
        rel = path.strip("/")
        if not rel:
            raise CloudBackendError(
                CloudBackendErrorKind.INVALID_REQUEST,
                "delete_project_folder_file: path must be non-empty",
                backend=self.backend_id,
                retryable=False,
            )
        url = f"{base_path}/{quote(rel, safe='/')}"
        try:
            resp = await self._agent_client.delete(url)
        except httpx.HTTPError as e:
            raise self._map_http_error(e) from e
        if resp.status_code in (200, 204):
            return
        if resp.status_code == 404:
            if if_exists:
                return
            raise CloudBackendError(
                CloudBackendErrorKind.NOT_FOUND,
                f"file {path!r} not found in group folder {handle.native_id}",
                backend=self.backend_id,
                status_code=404,
            )
        raise CloudBackendError(
            CloudBackendErrorKind.UNKNOWN,
            f"DELETE file {path!r}: unexpected status {resp.status_code}",
            backend=self.backend_id,
            status_code=resp.status_code,
        )

    # ------------------------------------------------------------- Session folders

    @instrument_backend_op("ensure_session_folder")
    async def ensure_session_folder(
        self, *, session_id: str, exclusive: bool = False
    ) -> SessionFolderHandle:
        """Create a session folder under the agent-service user's home.

        ``exclusive`` refuses a folder that exists already
        (``ALREADY_EXISTS``) instead of reusing it: the caller has no record
        that the folder is its own."""
        self._ensure_ready()
        folder_path = f"sessions/{session_id}"
        dav_prefix = self._dav_path(f"/remote.php/dav/files/{self._agent_user}")
        parts = folder_path.strip("/").split("/")
        try:
            # The leaf first: ``sessions/`` is there for every session but
            # the installation's first, so one MKCOL is the usual cost.
            # Nextcloud answers 409 when a parent is missing: create the
            # parents, then the leaf once more.
            resp = await self._mkcol(dav_prefix, parts)
            if resp.status_code == 409:
                await self._mkcol_parents(dav_prefix, parts[:-1])
                resp = await self._mkcol(dav_prefix, parts)
                if resp.status_code == 409:
                    # Never ALREADY_EXISTS (which ``_map_http_error`` makes
                    # of a 409): that would record the session's folder as
                    # someone else's and refuse every later attempt.
                    raise CloudBackendError(
                        CloudBackendErrorKind.UNAVAILABLE,
                        f"Session folder '{folder_path}': its parent is missing "
                        "after it was created",
                        backend=self.backend_id,
                        status_code=409,
                        retryable=True,
                    )
            if resp.status_code == 405 and exclusive:
                raise CloudBackendError(
                    CloudBackendErrorKind.ALREADY_EXISTS,
                    f"Session folder '{folder_path}' already exists",
                    backend=self.backend_id,
                    status_code=405,
                )
            # 201 = created, 405 = already exists — both fine.
            if resp.status_code not in (201, 405):
                resp.raise_for_status()
            logger.info(f"Created session folder: {folder_path}")
            return SessionFolderHandle(
                backend=self.backend_id,
                native_id=folder_path,
            )
        except httpx.HTTPError as e:
            raise self._map_http_error(e) from e

    @instrument_backend_op("delete_session_folder")
    async def delete_session_folder(
        self, handle: SessionFolderHandle, *, if_exists: bool = True
    ) -> None:
        self._ensure_ready()
        folder_path = handle.native_id
        try:
            url = self._dav_path(
                f"/remote.php/dav/files/{self._agent_user}/{folder_path}"
            )
            resp = await self._agent_client.delete(url)
            if resp.status_code == 204:
                logger.info(f"Deleted session folder: {folder_path}")
                return
            if resp.status_code == 404:
                if if_exists:
                    logger.debug(f"Session folder '{folder_path}' already gone")
                    return
                raise CloudBackendError(
                    CloudBackendErrorKind.NOT_FOUND,
                    f"Session folder '{folder_path}' not found",
                    backend=self.backend_id,
                    status_code=404,
                )
            resp.raise_for_status()
        except CloudBackendError:
            raise
        except httpx.HTTPError as e:
            raise self._map_http_error(e) from e

    @instrument_backend_op("share_session_folder")
    async def share_session_folder(
        self, handle: SessionFolderHandle, user_id: UserId
    ) -> ShareHandle:
        """Share a session folder with a user via OCS Share API.

        Rate-limited via a client-side leaky bucket to stay under the
        NC 30.0.10+ ``20 shares / 10 min`` server ceiling.
        """
        self._ensure_ready()
        folder_path = handle.native_id
        await self._share_bucket.acquire()
        try:
            resp = await self._agent_client.post(
                "/ocs/v2.php/apps/files_sharing/api/v1/shares",
                params={"format": "json"},
                data={
                    "path": f"/{folder_path}",
                    "shareType": "0",  # 0 = user share
                    "shareWith": str(user_id),
                    "permissions": str(_SESSION_SHARE_PERMISSIONS),
                },
            )
            resp.raise_for_status()
            self._assert_not_html(resp)
            data = resp.json()
            share_id = data.get("ocs", {}).get("data", {}).get("id")
            if not share_id:
                raise CloudBackendError(
                    CloudBackendErrorKind.UNKNOWN,
                    "OCS share response missing id",
                    backend=self.backend_id,
                    raw=data,
                )
            logger.info(
                f"Shared session folder '{folder_path}' with user '{user_id}' "
                f"(share_id={share_id})"
            )
            return ShareHandle(
                backend=self.backend_id,
                native_id=str(share_id),
            )
        except CloudBackendError:
            raise
        except httpx.HTTPError as e:
            raise self._map_http_error(e) from e

    @instrument_backend_op("revoke_session_share")
    async def revoke_session_share(
        self, share: ShareHandle, *, if_exists: bool = True
    ) -> None:
        """Revoke a session-folder share via OCS DELETE."""
        self._ensure_ready()
        try:
            share_id = int(share.native_id)
        except (ValueError, TypeError) as e:
            raise CloudBackendError(
                CloudBackendErrorKind.INVALID_REQUEST,
                f"non-integer share native_id: {share.native_id!r}",
                backend=self.backend_id,
            ) from e
        try:
            resp = await self._agent_client.delete(
                f"/ocs/v2.php/apps/files_sharing/api/v1/shares/{share_id}",
                params={"format": "json"},
            )
            if resp.status_code == 200:
                logger.info(f"Revoked session share id={share_id}")
                return
            if resp.status_code == 404:
                if if_exists:
                    logger.debug(f"Session share id={share_id} already gone")
                    return
                raise CloudBackendError(
                    CloudBackendErrorKind.NOT_FOUND,
                    f"Share id={share_id} not found",
                    backend=self.backend_id,
                    status_code=404,
                )
            resp.raise_for_status()
        except CloudBackendError:
            raise
        except httpx.HTTPError as e:
            raise self._map_http_error(e) from e

    def get_session_folder_browser_url(
        self, handle: SessionFolderHandle
    ) -> Optional[str]:
        """Browser URL for a user to view a shared session folder."""
        folder_name = handle.native_id.rstrip("/").split("/")[-1]
        return f"{self._public_url}/apps/files/?dir=/{quote(folder_name)}"

    def get_session_folder_webdav_url(
        self, handle: SessionFolderHandle
    ) -> Optional[str]:
        """Internal WebDAV URL for agent access to a session folder."""
        return self._dav_url(
            f"/remote.php/dav/files/{self._agent_user}/{handle.native_id}/"
        )

    @instrument_backend_op("put_session_file")
    async def put_session_file(
        self,
        handle: SessionFolderHandle,
        *,
        path: str,
        content: bytes,
        content_type: Optional[str] = None,
    ) -> None:
        """PUT one file into a session folder, creating missing parents."""
        self._ensure_ready()
        rel = path.strip("/")
        if not rel:
            raise CloudBackendError(
                CloudBackendErrorKind.INVALID_REQUEST,
                "put_session_file: path must be non-empty",
                backend=self.backend_id,
                retryable=False,
            )
        folder_path = handle.native_id.strip("/")
        try:
            await self._put_creating_parents(
                self._dav_path(f"/remote.php/dav/files/{self._agent_user}"),
                folder_path.split("/") + rel.split("/"),
                content=content,
                content_type=content_type,
            )
        except httpx.HTTPError as e:
            raise self._map_http_error(e) from e

    async def _mkcol(self, dav_prefix: str, segments: list[str]) -> httpx.Response:
        return await self._agent_client.request(
            "MKCOL",
            f"{dav_prefix}/{quote('/'.join(segments), safe='/')}",
        )

    async def _mkcol_parents(self, dav_prefix: str, segments: list[str]) -> None:
        """MKCOL every prefix of ``segments``, top-down. 201 (created) and
        405 (already there) both pass; anything else raises."""
        for i in range(len(segments)):
            resp = await self._mkcol(dav_prefix, segments[: i + 1])
            if resp.status_code not in (201, 405):
                resp.raise_for_status()

    async def _put_creating_parents(
        self,
        dav_prefix: str,
        segments: list[str],
        *,
        content: bytes,
        content_type: Optional[str],
    ) -> httpx.Response:
        """PUT ``segments`` under ``dav_prefix``; when its parent may be
        missing (Nextcloud 31 answers a PUT there with 404, plain sabre/dav
        with 409), MKCOL the parents and PUT once more. A file whose folders
        are there costs one request, not one MKCOL per parent plus the PUT."""
        url = f"{dav_prefix}/{quote('/'.join(segments), safe='/')}"
        headers: dict[str, str] = {}
        if content_type:
            headers["Content-Type"] = content_type
        put_resp = await self._agent_client.put(
            url,
            headers=headers,
            content=content,
        )
        if put_resp.status_code in (404, 409) and len(segments) > 1:
            await self._mkcol_parents(dav_prefix, segments[:-1])
            put_resp = await self._agent_client.put(
                url,
                headers=headers,
                content=content,
            )
        if put_resp.status_code not in (200, 201, 204):
            put_resp.raise_for_status()
        return put_resp

    # ------------------------------------------------------------ Internal helpers

    def _ensure_ready(self) -> None:
        """Raise UNAVAILABLE if the backend is not initialized."""
        if not self._initialized or self._client is None:
            raise CloudBackendError(
                CloudBackendErrorKind.UNAVAILABLE,
                "Nextcloud backend not initialized",
                backend=self.backend_id,
                retryable=False,
            )

    def _assert_not_html(self, resp: httpx.Response) -> None:
        """Catch OCS-APIRequest header drops.

        When the OCS-APIRequest header is missing Nextcloud redirects to
        ``/login`` which httpx follows, yielding a 200 with an HTML body
        that looks like success. This guard converts that class of
        silent failure into an explicit AUTHENTICATION_FAILED error.
        """
        ct = resp.headers.get("content-type", "")
        if "text/html" in ct.lower():
            raise CloudBackendError(
                CloudBackendErrorKind.AUTHENTICATION_FAILED,
                "Nextcloud returned HTML — likely an auth redirect "
                "(missing OCS-APIRequest header or expired session)",
                backend=self.backend_id,
                status_code=resp.status_code,
                raw={"content_type": ct, "text": resp.text[:500]},
            )

    def _map_http_error(self, exc: Exception) -> CloudBackendError:
        """Map an ``httpx`` exception to a ``CloudBackendError``."""
        if isinstance(exc, httpx.HTTPStatusError):
            resp = exc.response
            status = resp.status_code
            kind_map = {
                400: CloudBackendErrorKind.INVALID_REQUEST,
                401: CloudBackendErrorKind.AUTHENTICATION_FAILED,
                403: CloudBackendErrorKind.PERMISSION_DENIED,
                404: CloudBackendErrorKind.NOT_FOUND,
                409: CloudBackendErrorKind.ALREADY_EXISTS,
                413: CloudBackendErrorKind.QUOTA_EXCEEDED,
                429: CloudBackendErrorKind.THROTTLED,
            }
            kind = kind_map.get(status)
            if kind is None:
                kind = (
                    CloudBackendErrorKind.UNAVAILABLE
                    if 500 <= status < 600
                    else CloudBackendErrorKind.UNKNOWN
                )
            retryable = kind in (
                CloudBackendErrorKind.THROTTLED,
                CloudBackendErrorKind.UNAVAILABLE,
                CloudBackendErrorKind.TIMEOUT,
            )
            raw: Optional[dict[str, Any]]
            try:
                raw = resp.json()
            except ValueError:
                raw = {"text": resp.text[:500]}
            request_id = resp.headers.get("x-request-id") or resp.headers.get(
                "x-nextcloud-request-id"
            )
            return CloudBackendError(
                kind,
                f"HTTP {status} from {resp.request.method} {resp.request.url}",
                backend=self.backend_id,
                status_code=status,
                request_id=request_id,
                raw=raw,
                retryable=retryable,
            )
        if isinstance(exc, (httpx.ReadTimeout, httpx.WriteTimeout, httpx.PoolTimeout)):
            return CloudBackendError(
                CloudBackendErrorKind.TIMEOUT,
                f"{type(exc).__name__}: {exc}",
                backend=self.backend_id,
                retryable=True,
            )
        if isinstance(exc, httpx.ConnectError):
            return CloudBackendError(
                CloudBackendErrorKind.UNAVAILABLE,
                f"connection error: {exc}",
                backend=self.backend_id,
                retryable=True,
            )
        if isinstance(exc, httpx.RequestError):
            return CloudBackendError(
                CloudBackendErrorKind.UNAVAILABLE,
                f"request error: {type(exc).__name__}: {exc}",
                backend=self.backend_id,
                retryable=True,
            )
        return CloudBackendError(
            CloudBackendErrorKind.UNKNOWN,
            f"{type(exc).__name__}: {exc}",
            backend=self.backend_id,
        )

    async def _grant_group_access(
        self, folder_id: int, group_id: str, permissions: int
    ) -> None:
        assert self._client is not None  # guarded by _ensure_ready
        resp = await self._client.post(
            f"/index.php/apps/groupfolders/folders/{folder_id}/groups",
            params={"format": "json"},
            data={"group": group_id},
        )
        self._groupfolders_data(resp, op=f"grant group {group_id} on folder")

        resp = await self._client.post(
            f"/index.php/apps/groupfolders/folders/{folder_id}/groups/{group_id}",
            params={"format": "json"},
            data={"permissions": str(permissions)},
        )
        self._groupfolders_data(resp, op=f"set group {group_id} permissions")

    #: A Group Folders refusal's OCS statuscode, by the kind it raises.
    _GROUPFOLDERS_REFUSAL_KINDS = {
        400: CloudBackendErrorKind.INVALID_REQUEST,
        401: CloudBackendErrorKind.AUTHENTICATION_FAILED,
        403: CloudBackendErrorKind.PERMISSION_DENIED,
        404: CloudBackendErrorKind.NOT_FOUND,
    }

    def _groupfolders_data(self, resp: httpx.Response, *, op: str) -> Any:
        """The ``ocs.data`` of a Group Folders answer, or raise.

        Group Folders is reached through index.php, which speaks OCS v1:
        a refusal is HTTP 200 too, with ``data: []``, so only
        ``ocs.meta.statuscode`` tells (100 OK; 200 is v2's OK). Groupfolders
        20+ (Nextcloud 32) refuses a mount point that is taken with OCS 400,
        and a call that needs a confirmed password gets OCS 403.
        """
        resp.raise_for_status()
        self._assert_not_html(resp)
        code = self._ocs_statuscode(resp)
        if code in (100, 200):
            return resp.json()["ocs"].get("data")
        try:
            message = resp.json()["ocs"]["meta"].get("message")
        except (AttributeError, KeyError, TypeError, ValueError):
            message = None
        raise CloudBackendError(
            self._GROUPFOLDERS_REFUSAL_KINDS.get(code, CloudBackendErrorKind.UNKNOWN),
            f"{op} refused: HTTP {resp.status_code}, ocs statuscode {code}",
            backend=self.backend_id,
            vendor_code=None if code is None else str(code),
            vendor_message=str(message) if message else None,
            status_code=resp.status_code,
            retryable=False,
        )

    # ------------------------------------------------ protected cloud mode: RO reader

    @staticmethod
    def _ocs_statuscode(resp: httpx.Response) -> Optional[int]:
        try:
            payload = resp.json()
            if not isinstance(payload, dict):
                return None
            ocs = payload.get("ocs")
            if not isinstance(ocs, dict):
                return None
            meta = ocs.get("meta")
            if not isinstance(meta, dict):
                return None
            code = meta.get("statuscode")
            return code if type(code) is int else None
        except (AttributeError, TypeError, ValueError):
            return None

    def _require_ocs_status(
        self, resp: httpx.Response, *, ok: set[int], op: str
    ) -> None:
        """Assert an OCS response is one of ``ok`` (by envelope statuscode), else
        raise. HTTP success without an exact OCS status is not effect proof."""
        code = self._ocs_statuscode(resp)
        if code in ok:
            return
        raise CloudBackendError(
            CloudBackendErrorKind.UNKNOWN,
            f"{op} failed: HTTP {resp.status_code}, ocs statuscode {code}",
            backend=self.backend_id,
            status_code=resp.status_code,
        )

    async def _delete_group(self, group_id: str) -> None:
        resp = await self._client.delete(
            f"/ocs/v2.php/cloud/groups/{group_id}", params={"format": "json"}
        )
        # Nextcloud 31 returns HTTP 400 + OCS 101 for an absent group. Older
        # releases used 998/404. Both are exact "already gone" evidence on
        # this DELETE-only path, so revoke remains idempotent across versions.
        if resp.status_code == 404:
            return
        self._require_ocs_status(
            resp,
            ok={100, 101, 200, 998},
            op=f"delete RO grant group {group_id}",
        )

    async def _dispatch_protected_effect(
        self,
        dispatch: Callable[[str, str, bytes], Awaitable[httpx.Response]],
        *,
        method: str,
        path: str,
        form: dict[str, str],
        ok: set[int],
        op: str,
    ) -> None:
        """Dispatch one authority-creating request through the signed lane.

        The callback is responsible for persisting the exact pre-effect intent,
        sending the canonical path with no query, and durably closing its causal
        horizon.  Keeping the raw ``httpx`` client out of this helper makes it
        impossible for protected-reader creation to silently fall back to an
        ordinary admin request.
        """

        body = urlencode(form).encode("ascii")
        try:
            response = await dispatch(method, path, body)
        except httpx.HTTPError as exc:
            raise self._map_http_error(exc) from exc
        if not isinstance(response, httpx.Response):
            raise CloudBackendError(
                CloudBackendErrorKind.UNKNOWN,
                f"{op} returned no authenticated response",
                backend=self.backend_id,
            )
        self._require_ocs_status(response, ok=ok, op=op)

    async def grant_protected_reader_attempt(
        self,
        plan: ProtectedNextcloudReaderGrantPlan,
        *,
        credentials: str,
        dispatch_effect: Callable[[str, str, bytes], Awaitable[httpx.Response]],
    ) -> RoReaderGrant:
        """Create one attempt-unique reader and its read-only folder grant.

        ``credentials`` is generated and encrypted in the durable engage row
        before this method is called.  The same value is used on every retry;
        there is no post-grant password rotation and therefore no window in
        which a delayed attempt can invalidate another thread's credential.
        Every POST is forced through ``dispatch_effect`` so no authority can be
        created without append-once request evidence and an attested deadline.
        """

        self._ensure_ready()
        grant = self.build_protected_reader_grant(
            plan,
            credentials=credentials,
        )
        if not callable(dispatch_effect):
            raise CloudBackendError(
                CloudBackendErrorKind.INVALID_REQUEST,
                "protected reader attempt authority is incomplete",
                backend=self.backend_id,
                retryable=False,
            )

        await self._dispatch_protected_effect(
            dispatch_effect,
            method="POST",
            path=self._protected_effect_origin_path("/ocs/v2.php/cloud/users"),
            form={"userid": plan.reader_id, "password": credentials},
            ok={100, 200, 102},
            op="create protected reader attempt",
        )
        await self._dispatch_protected_effect(
            dispatch_effect,
            method="POST",
            path=self._protected_effect_origin_path("/ocs/v2.php/cloud/groups"),
            form={"groupid": plan.group_id},
            ok={100, 200, 102},
            op="create protected reader grant group",
        )
        await self._dispatch_protected_effect(
            dispatch_effect,
            method="POST",
            path=self._protected_effect_origin_path(
                f"/index.php/apps/groupfolders/folders/{plan.folder_id}/groups"
            ),
            form={"group": plan.group_id},
            ok={100, 200},
            op="attach protected grant group to folder",
        )
        # Groupfolders initially creates a broad ACL.  Membership is added only
        # after this exact downgrade has succeeded, so the reader never observes
        # write authority even if the process dies between the two requests.
        await self._dispatch_protected_effect(
            dispatch_effect,
            method="POST",
            path=self._protected_effect_origin_path(
                f"/index.php/apps/groupfolders/folders/{plan.folder_id}/groups/"
                f"{plan.group_id}"
            ),
            form={"permissions": str(_READ_PERMISSION)},
            ok={100, 200},
            op="set protected reader grant read-only",
        )
        await self._dispatch_protected_effect(
            dispatch_effect,
            method="POST",
            path=self._protected_effect_origin_path(
                f"/ocs/v2.php/cloud/users/{plan.reader_id}/groups"
            ),
            form={"groupid": plan.group_id},
            ok={100, 200, 102},
            op="attach protected reader to grant group",
        )

        return grant

    def build_protected_reader_grant(
        self,
        plan: ProtectedNextcloudReaderGrantPlan,
        *,
        credentials: str,
    ) -> RoReaderGrant:
        """Build the exact credential projection without causing an effect."""

        if (
            not isinstance(plan, ProtectedNextcloudReaderGrantPlan)
            or plan.backend_instance_id != self._backend_instance_id
            or not isinstance(credentials, str)
            or not credentials
        ):
            raise CloudBackendError(
                CloudBackendErrorKind.INVALID_REQUEST,
                "protected reader attempt authority is incomplete",
                backend=self.backend_id,
                retryable=False,
            )
        return RoReaderGrant(
            reader_id=plan.reader_id,
            grant_handle=plan.grant_handle,
            webdav_url=self._dav_url(
                f"/remote.php/dav/files/{plan.reader_id}/"
                f"{quote(plan.mountpoint, safe='')}/"
            ),
            credentials=credentials,
            auth_kind="basic",
        )

    async def _delete_user(self, reader_id: str) -> None:
        response = await self._client.delete(
            f"/ocs/v2.php/cloud/users/{reader_id}",
            params={"format": "json"},
        )
        if response.status_code == 404:
            return
        self._require_ocs_status(
            response,
            # Nextcloud 31: HTTP 400 + OCS 101 means this exact user is
            # absent. See the matching group cleanup above.
            ok={100, 101, 200, 998},
            op=f"delete protected reader {reader_id}",
        )

    async def revoke_protected_reader_attempt(
        self,
        plan: ProtectedNextcloudReaderGrantPlan,
    ) -> None:
        """Idempotently remove exactly one attempt's group and principal.

        Access is removed before the credential principal.  Both identities are
        full-attempt-derived and the canonical plan has already been checked
        against durable backend/source authority, so a delayed A cleanup cannot
        address B even when both attempts belong to the same user or thread.
        """

        self._ensure_ready()
        if (
            not isinstance(plan, ProtectedNextcloudReaderGrantPlan)
            or plan.backend_instance_id != self._backend_instance_id
        ):
            raise CloudBackendError(
                CloudBackendErrorKind.INVALID_REQUEST,
                "protected reader revoke authority is incomplete",
                backend=self.backend_id,
                retryable=False,
            )
        await self._delete_group(plan.group_id)
        await self._delete_user(plan.reader_id)

    # ------------------------------------------------------ per-folder grants

    def _folder_principal_ids(
        self, principal_id: str, group_id: str, kind: Optional[str] = None
    ) -> str:
        """The grant kind ``principal_id`` and ``group_id`` name, or raise.

        Both must be one per-folder grant's (same kind, same row id), and
        ``kind``, when given, theirs: these methods create and delete
        Nextcloud accounts, so they refuse any other name outright.
        """
        principal = _FOLDER_PRINCIPAL_RE.fullmatch(str(principal_id or ""))
        group = _FOLDER_GROUP_RE.fullmatch(str(group_id or ""))
        if (
            principal is None
            or group is None
            or principal.group(1) != _FOLDER_GROUP_KIND[group.group(1)]
            or principal.group(2) != group.group(2)
            or (kind is not None and principal.group(1) != kind)
        ):
            raise CloudBackendError(
                CloudBackendErrorKind.INVALID_REQUEST,
                "per-folder grant principal is malformed",
                backend=self.backend_id,
                retryable=False,
            )
        return principal.group(1)

    def folder_grant_webdav_url(
        self, handle: ProjectFolderHandle, principal_id: str
    ) -> Optional[str]:
        """The Group Folder's internal WebDAV URL as ``principal_id``.

        The groupfolders namespace, as the service account's mounts use it:
        it lists only the Group Folders the principal is granted (exactly
        this one), whatever its own home holds.
        """
        mountpoint = handle.vendor_meta.get("mountpoint")
        if not mountpoint or not principal_id:
            return None
        return self._dav_url(
            "/remote.php/dav/groupfolders/"
            f"{quote(str(principal_id), safe='')}/{quote(str(mountpoint), safe='')}/"
        )

    async def _folder_group_ids(self, folder_id: int) -> set[str]:
        """The groups a Group Folder grants (``POST .../groups`` is not
        idempotent: a second one fails the folder's unique constraint)."""
        resp = await self._client.get(
            f"/index.php/apps/groupfolders/folders/{folder_id}",
            params={"format": "json"},
        )
        data = self._groupfolders_data(resp, op=f"read group folder {folder_id}")
        groups = data.get("groups") if isinstance(data, dict) else None
        if isinstance(groups, dict):
            return {str(key) for key in groups}
        if isinstance(groups, list):
            return {
                str(item.get("id") or item.get("group_id") or "")
                for item in groups
                if isinstance(item, dict)
            }
        return set()

    @instrument_backend_op("ensure_folder_principal")
    async def ensure_folder_principal(
        self,
        handle: ProjectFolderHandle,
        *,
        principal_id: str,
        group_id: str,
        password: str,
        kind: str,
    ) -> None:
        """Create (or complete) one per-folder grant's principal.

        The order is ``grant_protected_reader_attempt``'s, through the plain
        admin client (the signed lane accepts only protected attempts): the
        user with its stored password and a 0 B quota, its group, the
        group's grant on the folder, the grant's permissions, and only then
        the membership, so the principal never observes Group Folders' broad
        default. Every step accepts "already done", so a retry completes a
        crashed attempt. Then the principal must read the folder; a refused
        password is reset to the stored one once (a principal a lost attempt
        created with another). A folder not at its path (404 while the
        principal's own groupfolders root reads) does not fail the grant: its
        mount reports not_found, as any folder that went missing does.
        """
        self._ensure_ready()
        grant_kind = self._folder_principal_ids(principal_id, group_id, kind)
        webdav_url = self.folder_grant_webdav_url(handle, principal_id)
        try:
            folder_id = int(handle.native_id)
        except (TypeError, ValueError):
            folder_id = 0
        if folder_id <= 0 or not webdav_url or not password:
            raise CloudBackendError(
                CloudBackendErrorKind.INVALID_REQUEST,
                "per-folder grant names no Group Folder or no password",
                backend=self.backend_id,
                retryable=False,
            )
        permissions = _FOLDER_GRANT_PERMISSIONS[grant_kind]
        try:
            resp = await self._client.post(
                "/ocs/v2.php/cloud/users",
                params={"format": "json"},
                data={"userid": principal_id, "password": password},
            )
            self._require_ocs_status(
                resp, ok={100, 200, 102}, op="create folder grant principal"
            )
            # A full Nextcloud user, but with no room of its own: what it
            # writes lands in its folder (the Group Folder's own quota).
            # Set on every ensure, so a principal made before this gets it
            # at its next one.
            resp = await self._client.put(
                f"/ocs/v2.php/cloud/users/{principal_id}",
                params={"format": "json"},
                data={"key": "quota", "value": _FOLDER_PRINCIPAL_QUOTA},
            )
            self._require_ocs_status(
                resp, ok={100, 200}, op="set folder grant principal quota"
            )
            resp = await self._client.post(
                "/ocs/v2.php/cloud/groups",
                params={"format": "json"},
                data={"groupid": group_id},
            )
            self._require_ocs_status(
                resp, ok={100, 200, 102}, op="create folder grant group"
            )
            if group_id not in await self._folder_group_ids(folder_id):
                resp = await self._client.post(
                    f"/index.php/apps/groupfolders/folders/{folder_id}/groups",
                    params={"format": "json"},
                    data={"group": group_id},
                )
                self._require_ocs_status(
                    resp, ok={100, 200}, op="attach folder grant group"
                )
            resp = await self._client.post(
                f"/index.php/apps/groupfolders/folders/{folder_id}/groups/{group_id}",
                params={"format": "json"},
                data={"permissions": str(permissions)},
            )
            self._require_ocs_status(
                resp, ok={100, 200}, op="set folder grant permissions"
            )
            resp = await self._client.post(
                f"/ocs/v2.php/cloud/users/{principal_id}/groups",
                params={"format": "json"},
                data={"groupid": group_id},
            )
            self._require_ocs_status(
                resp, ok={100, 200, 102}, op="add folder grant principal to group"
            )
            status = await self._principal_reads(webdav_url, principal_id, password)
            if status == 401:
                resp = await self._client.put(
                    f"/ocs/v2.php/cloud/users/{principal_id}",
                    params={"format": "json"},
                    data={"key": "password", "value": password},
                )
                self._require_ocs_status(
                    resp, ok={100, 200}, op="reset folder grant password"
                )
                status = await self._principal_reads(webdav_url, principal_id, password)
            if status == 404 and (
                await self._principal_reads(
                    webdav_url.rstrip("/").rsplit("/", 1)[0] + "/",
                    principal_id,
                    password,
                )
                == 207
            ):
                # The principal is live, but its folder is not at the
                # handle's path (moved, or gone): the grant stands, and the
                # mount says not_found, as for any folder that went missing.
                logger.warning(
                    "Per-folder principal %s: its Group Folder %s is not at its path",
                    principal_id,
                    folder_id,
                )
                status = 207
        except httpx.HTTPError as e:
            raise self._map_http_error(e) from e
        if status != 207:
            raise CloudBackendError(
                CloudBackendErrorKind.AUTHENTICATION_FAILED
                if status == 401
                else CloudBackendErrorKind.UNKNOWN,
                f"folder grant principal cannot read its folder: HTTP {status}",
                backend=self.backend_id,
                status_code=status,
            )

    async def _principal_reads(
        self, webdav_url: str, principal_id: str, password: str
    ) -> int:
        """The status of a ``Depth: 0`` PROPFIND of the folder as the
        principal (207 when it reads it)."""
        resp = await self._client.request(
            "PROPFIND",
            webdav_url,
            headers={"Depth": "0"},
            auth=(principal_id, password),
        )
        return resp.status_code

    @instrument_backend_op("revoke_folder_principal")
    async def revoke_folder_principal(
        self, *, principal_id: str, group_id: str
    ) -> None:
        """Remove one per-folder grant: its group first (which drops the
        folder grant with it), then its principal. Idempotent."""
        self._ensure_ready()
        self._folder_principal_ids(principal_id, group_id)
        try:
            await self._delete_group(group_id)
            await self._delete_user(principal_id)
        except httpx.HTTPError as e:
            raise self._map_http_error(e) from e

    def folder_principal_client(
        self, principal_id: str, password: str
    ) -> httpx.AsyncClient:
        """A client authenticated as a per-folder principal (the read-only
        probe's). The caller closes it."""
        if _FOLDER_PRINCIPAL_RE.fullmatch(str(principal_id or "")) is None:
            raise CloudBackendError(
                CloudBackendErrorKind.INVALID_REQUEST,
                "per-folder grant principal is malformed",
                backend=self.backend_id,
                retryable=False,
            )
        return httpx.AsyncClient(
            base_url=self._base_url,
            auth=(principal_id, password),
            timeout=30.0,
        )

    async def seed_canary_fixture(self, handle: ProjectFolderHandle) -> CanaryFixture:
        """Write a real canary file with the WRITE identity and discover REAL
        version/trash ids so the RO probe's CVE side channels target ids the
        server actually knows (design §11.4). A ref left None keeps that side
        channel inconclusive → the strict engage gate refuses (fail-closed)."""
        path = ".srw-ro-canary/probe.txt"
        fileid = await self._put_canary_and_get_fileid(handle, path)
        version_ref = await self._enumerate_version_ref(fileid) if fileid else None
        trash_ref = await self._seed_and_enumerate_trash_ref(handle)
        return CanaryFixture(path=path, version_ref=version_ref, trash_ref=trash_ref)

    async def remove_canary_fixture(
        self, handle: ProjectFolderHandle, fixture: CanaryFixture
    ) -> None:
        try:
            await self.delete_project_folder_file(
                handle, path=fixture.path, if_exists=True
            )
        except CloudBackendError:
            pass
        # Permanently purge the trash-restore canary so protected-mode engages
        # don't accumulate trashed items. Best-effort — a lingering item only
        # wastes trash space, never affects correctness.
        if fixture.trash_ref:
            user = self.webdav_credentials.get("username")
            if user:
                purge_url = self._dav_path(
                    f"/remote.php/dav/trashbin/{user}/trash/"
                    f"{quote(fixture.trash_ref, safe='')}"
                )
                try:
                    await self._agent_client.request(
                        "DELETE",
                        purge_url,
                    )
                except httpx.HTTPError:
                    pass

    async def _put_canary_and_get_fileid(
        self, handle: ProjectFolderHandle, path: str
    ) -> Optional[str]:
        """PUT the canary (write identity) and return its numeric OC-FileId."""
        resp = await self._put_project_folder_file_bytes_raw(
            handle, path=path, content=b"canary"
        )
        fid = resp.headers.get("OC-FileId") if resp is not None else None
        if not fid:
            return None
        # Real OC-FileId headers are `{fileid}{instance-suffix}` (e.g.
        # "137occ7ab92kf") where the suffix can itself contain digits — a
        # naive "collect every digit char" (the original bug here) would
        # read that as "137792" instead of "137". The versions API keys on
        # the LEADING numeric run only, so take the leading digit run and
        # stop at the first non-digit.
        digits = "".join(itertools.takewhile(str.isdigit, fid))
        return digits or None

    async def _put_project_folder_file_bytes_raw(
        self,
        handle: ProjectFolderHandle,
        *,
        path: str,
        content: bytes,
        content_type: Optional[str] = None,
    ) -> Optional[httpx.Response]:
        """Same PUT-first idiom as ``put_project_folder_file_bytes``, but
        returns the PUT response so the caller can read response headers
        (``OC-FileId``) — the public method discards it and returns ``None``.
        """
        self._ensure_ready()
        base_path = self._groupfolder_dav_base(handle)
        rel = path.strip("/")
        if not rel:
            raise CloudBackendError(
                CloudBackendErrorKind.INVALID_REQUEST,
                "_put_project_folder_file_bytes_raw: path must be non-empty",
                backend=self.backend_id,
                retryable=False,
            )
        try:
            return await self._put_creating_parents(
                base_path, rel.split("/"), content=content, content_type=content_type
            )
        except httpx.HTTPError as e:
            raise self._map_http_error(e) from e

    async def _enumerate_version_ref(self, fileid: str) -> Optional[str]:
        """Return ``{fileid}/{versionid}`` for the newest version, or None.

        A brand-new single-write file may have zero versions; that's fine —
        None keeps the versions side channel inconclusive (fail-closed)."""
        user = self.webdav_credentials.get("username")
        if not user:
            return None
        url = self._dav_path(f"/remote.php/dav/versions/{user}/versions/{fileid}")
        try:
            resp = await self._agent_client.request(
                "PROPFIND",
                url,
                headers={"Depth": "1"},
            )
        except httpx.HTTPError:
            return None
        if resp.status_code != 207:
            return None
        version_id = self._first_child_leaf(resp.text, self_segment=fileid)
        return f"{fileid}/{version_id}" if version_id else None

    # Basename of the throwaway file the trash canary seeds + deletes. The
    # trash-item name it produces is ``{this}.d{unix_ts}`` and is identical in
    # every groupfolder member's trash view, so the RO reader can target it.
    _TRASH_CANARY_NAME = "srw-ro-trash-canary.txt"

    async def _seed_and_enumerate_trash_ref(
        self, handle: ProjectFolderHandle
    ) -> Optional[str]:
        """Seed a real groupfolder-trashed item and return its trash-item name.

        The RO trash-restore CVE (GHSA-2vrq-fhmf-c49m) is a groupfolder member
        restoring a *team-folder*-trashed file — NOT a personal-files item. So
        create the precondition deterministically: PUT a throwaway file into
        the folder (write identity), DELETE it so it lands in the shared trash,
        then read the write identity's trashbin for the item. Its name
        (``{basename}.d{ts}``) is what every member — including the RO reader —
        sees for that deletion, so the reader's restore attempt can target it
        (live-confirmed on NC 31, 2026-07-12). Returns None if any step fails,
        leaving the side channel inconclusive → the strict gate refuses
        (fail-closed).
        """
        user = self.webdav_credentials.get("username")
        if not user:
            return None
        try:
            await self._put_project_folder_file_bytes_raw(
                handle, path=self._TRASH_CANARY_NAME, content=b"trash-canary"
            )
            await self.delete_project_folder_file(
                handle, path=self._TRASH_CANARY_NAME, if_exists=True
            )
        except CloudBackendError:
            return None
        url = self._dav_path(f"/remote.php/dav/trashbin/{user}/trash")
        try:
            resp = await self._agent_client.request(
                "PROPFIND",
                url,
                headers={"Depth": "1"},
            )
        except httpx.HTTPError:
            return None
        if resp.status_code != 207:
            return None
        hrefs = re.findall(r"<d:href>([^<]+)</d:href>", resp.text, flags=re.IGNORECASE)
        leaves = [unquote(h.rstrip("/").split("/")[-1]) for h in hrefs]
        # `{basename}.d{ts}` — newest (max) is the item we just seeded.
        matches = sorted(
            leaf for leaf in leaves if leaf.startswith(f"{self._TRASH_CANARY_NAME}.d")
        )
        return matches[-1] if matches else None

    @staticmethod
    def _first_child_leaf(xml: str, *, self_segment: Optional[str]) -> Optional[str]:
        """Return the trailing path segment of the first <d:href> that is a
        strict child (not the collection self-href). Used to pull a real
        version id or trashed-item name out of a Depth:1 PROPFIND body.

        A Depth:1 PROPFIND always re-states the queried collection itself as
        its own first ``<d:response>`` (WebDAV semantics; see the same
        self-entry filtering in ``_propfind.parse_propfind_entries``) — so
        without this filter the "first href" is the collection's own
        self-href, not a real child, on every live server response.
        """
        hrefs = re.findall(r"<d:href>([^<]+)</d:href>", xml, flags=re.IGNORECASE)
        for href in hrefs:
            seg = href.rstrip("/").rsplit("/", 1)[-1]
            if not seg:
                continue
            if self_segment is not None and seg == self_segment:
                continue  # the collection self-href
            return seg
        return None
