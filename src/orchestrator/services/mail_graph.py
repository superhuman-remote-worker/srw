"""Microsoft 365 application credentials stay in the encrypted connector."""

from __future__ import annotations

import base64
from datetime import date, datetime, timedelta, timezone
from uuid import UUID, uuid4
from urllib.parse import quote

import httpx
import jwt
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID

from shared.mail_addresses import address

PUBLIC_FIELDS = (
    "backend",
    "tenant_id",
    "client_id",
    "mailbox",
    "certificate",
    "expires_on",
)


def _new_certificate(client_id):
    private = rsa.generate_private_key(public_exponent=65537, key_size=3072)
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "SRW mail " + client_id)])
    now = datetime.now(timezone.utc)
    end = now + timedelta(days=365)
    cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(private.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=5))
        .not_valid_after(end)
        .sign(private, hashes.SHA256())
    )
    return {
        "certificate": cert.public_bytes(serialization.Encoding.PEM).decode(),
        "private_key": private.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        ).decode(),
        "expires_on": end.date().isoformat(),
    }


def validate(creds):
    if (
        set(creds)
        - set(PUBLIC_FIELDS)
        - {"client_secret", "private_key", "generate_certificate"}
    ):
        raise ValueError("Unexpected Microsoft 365 credential field")
    try:
        normalized = {
            "backend": "microsoft_graph",
            "tenant_id": str(UUID(str(creds["tenant_id"]))),
            "client_id": str(UUID(str(creds["client_id"]))),
            "mailbox": address(creds["mailbox"]).addr_spec,
        }
    except (ValueError, TypeError, KeyError, AttributeError) as exc:
        raise ValueError(
            "Enter a Microsoft tenant UUID, client UUID and mailbox address"
        ) from exc
    if (
        sum(
            bool(creds.get(k))
            for k in ("generate_certificate", "private_key", "client_secret")
        )
        != 1
    ):
        raise ValueError("Choose one Microsoft certificate or client secret")
    if creds.get("generate_certificate") is True:
        return {**normalized, **_new_certificate(normalized["client_id"])}
    if creds.get("private_key"):
        try:
            cert = x509.load_pem_x509_certificate(creds["certificate"].encode())
            key = serialization.load_pem_private_key(
                creds["private_key"].encode(), password=None
            )
            if (
                not isinstance(key, rsa.RSAPrivateKey)
                or key.key_size < 2048
                or key.public_key() != cert.public_key()
            ):
                raise ValueError
        except (ValueError, TypeError, KeyError, AttributeError) as exc:
            raise ValueError(
                "Invalid Microsoft application certificate or key"
            ) from exc
        return {
            **normalized,
            "private_key": creds["private_key"],
            "certificate": cert.public_bytes(serialization.Encoding.PEM).decode(),
            "expires_on": cert.not_valid_after_utc.date().isoformat(),
        }
    try:
        expiry = date.fromisoformat(creds["expires_on"])
        if (
            not isinstance(creds["client_secret"], str)
            or not creds["client_secret"].strip()
        ):
            raise ValueError
    except (KeyError, TypeError, ValueError) as exc:
        raise ValueError("A client secret and its expiry date are required") from exc
    return {
        **normalized,
        "client_secret": creds["client_secret"],
        "expires_on": expiry.isoformat(),
    }


def public_config(credentials):
    return {k: credentials[k] for k in PUBLIC_FIELDS if k in credentials}


async def token(creds, client):
    if date.fromisoformat(creds["expires_on"]) < datetime.now(timezone.utc).date():
        raise ValueError("Microsoft 365 credential expired. Rotate it before testing.")
    url = f"https://login.microsoftonline.com/{UUID(creds['tenant_id'])}/oauth2/v2.0/token"
    client_id = creds["client_id"]
    form = {
        "client_id": client_id,
        "grant_type": "client_credentials",
        "scope": "https://graph.microsoft.com/.default",
    }
    if "private_key" in creds:
        cert = x509.load_pem_x509_certificate(creds["certificate"].encode())
        thumb = (
            base64.urlsafe_b64encode(cert.fingerprint(hashes.SHA256()))
            .rstrip(b"=")
            .decode()
        )
        now = datetime.now(timezone.utc)
        signed = jwt.encode(
            {
                "aud": url,
                "iss": client_id,
                "sub": client_id,
                "jti": str(uuid4()),
                "iat": now,
                "nbf": now - timedelta(seconds=30),
                "exp": now + timedelta(minutes=5),
            },
            creds["private_key"],
            algorithm="PS256",
            headers={"x5t#S256": thumb},
        )
        form.update(
            client_assertion_type="urn:ietf:params:oauth:client-assertion-type:jwt-bearer",
            client_assertion=signed,
        )
    else:
        form["client_secret"] = creds["client_secret"]
    try:
        response = await client.post(url, data=form)
        response.raise_for_status()
        data = response.json()
        return {
            "access_token": data["access_token"],
            "expires_in": int(data["expires_in"]),
            "mailbox": creds["mailbox"],
        }
    except (httpx.HTTPError, ValueError, KeyError, TypeError) as exc:
        raise ValueError(
            "Microsoft token request failed. Check tenant, app and credential."
        ) from exc


async def check(creds, config):
    async with httpx.AsyncClient(trust_env=False, timeout=8) as client:
        try:
            grant = await token(creds, client)
        except ValueError as exc:
            return {"status": "error", "message": str(exc)}
        root = "https://graph.microsoft.com/v1.0/users/" + quote(
            creds["mailbox"], safe=""
        )
        try:
            headers = {
                "Authorization": "Bearer " + grant["access_token"],
                "Prefer": 'IdType="ImmutableId"',
            }
            folders = await client.get(
                root + "/mailFolders",
                headers=headers,
                params={"$select": "id,displayName", "$top": 100},
            )
            if folders.status_code == 403:
                return {
                    "status": "error",
                    "message": "Microsoft denied mailbox access. Check scoped Exchange roles.",
                }
            if folders.status_code == 404:
                return {"status": "error", "message": "Microsoft mailbox not found."}
            folders.raise_for_status()
            available = {f["displayName"].casefold() for f in folders.json()["value"]}
            for name in config.get("folders", []):
                if name.split("/")[0].casefold() not in available:
                    return {
                        "status": "error",
                        "message": "Configured folder not found on the first Microsoft folder page.",
                    }
            return {
                "status": "ok",
                "message": "Microsoft mailbox and folder access confirmed. Sending was not tested.",
            }
        except (httpx.HTTPError, ValueError, KeyError, TypeError):
            return {
                "status": "error",
                "message": "Microsoft mailbox folder check failed.",
            }
