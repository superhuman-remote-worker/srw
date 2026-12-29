"""Authenticated TLS for native mail. Probes dial only prechecked IPs."""

from __future__ import annotations

import imaplib
import smtplib
import socket
import ssl
from contextlib import suppress

from shared.tls_pinning import TlsPin


def endpoint(server, protocol):
    mode = server.get("security", "ssl")
    if mode not in ("ssl", "starttls"):
        raise ValueError("Mail requires TLS or STARTTLS")
    port = (
        server.get("port")
        or {
            "imap": {"ssl": 993, "starttls": 143},
            "smtp": {"ssl": 465, "starttls": 587},
        }[protocol][mode]
    )
    return {"host": server["host"].strip().lower(), "port": int(port), "security": mode}


def validate_pins(pins):
    if not isinstance(pins, dict) or set(pins) - {"imap", "smtp"}:
        raise ValueError("Invalid mail certificate pins")
    for kind, item in pins.items():
        if (
            not isinstance(item, dict)
            or set(item) != {"host", "port", "security", "certificate"}
            or not isinstance(item["host"], str)
            or not isinstance(item["port"], int)
            or not isinstance(item["certificate"], str)
            or len(item["certificate"]) > 64000
        ):
            raise ValueError("Invalid pinned mail endpoint")
        endpoint(item, kind)
        TlsPin.from_wire(item["certificate"])
    return pins


def _dial(ips, port, timeout):
    if not ips:
        raise ValueError("No approved mail address")
    last = None
    for ip in ips:
        try:
            return socket.create_connection((str(ip), port), timeout=timeout)
        except OSError as exc:
            last = exc
    raise last


def _connect(protocol, target, ctx, timeout, ips):
    host, port = target["host"], target["port"]
    implicit = target["security"] == "ssl"
    if protocol == "imap":
        base = imaplib.IMAP4_SSL if implicit else imaplib.IMAP4

        class CheckedImap(base):
            def _create_socket(self, timeout):
                sock = _dial(ips, port, timeout)
                return ctx.wrap_socket(sock, server_hostname=host) if implicit else sock

        client = (base if ips is None else CheckedImap)(
            host, port, timeout=timeout, **({"ssl_context": ctx} if implicit else {})
        )
    else:
        base = smtplib.SMTP_SSL if implicit else smtplib.SMTP

        class CheckedSmtp(base):
            def _get_socket(self, host, port, timeout):
                sock = _dial(ips, port, timeout)
                return ctx.wrap_socket(sock, server_hostname=host) if implicit else sock

        client = (base if ips is None else CheckedSmtp)(
            host, port, timeout=timeout, **({"context": ctx} if implicit else {})
        )
    if not implicit:
        try:
            if protocol == "smtp":
                client.ehlo()
                client.starttls(context=ctx)
            else:
                client.starttls(ssl_context=ctx)
        except Exception:
            disconnect(client, protocol)
            raise
    return client


def disconnect(client, protocol):
    with suppress(Exception):
        if protocol == "imap":
            client.shutdown()
        else:
            client.close()


def connect(protocol, server, pins, *, timeout=30, ips=None):
    """Authenticate the peer before login, including on STARTTLS upgrades."""
    target = endpoint(server, protocol)
    item = pins.get(protocol)
    if not item:
        return _connect(protocol, target, ssl.create_default_context(), timeout, ips)
    if any(item.get(k) != v for k, v in target.items()):
        raise ValueError("The trusted mail certificate belongs to a different endpoint")
    pin = TlsPin.from_wire(item["certificate"])
    from shared.tls_pinning import pinned_ssl_context

    client = _connect(protocol, target, pinned_ssl_context(pin), timeout, ips)
    try:
        # Trusting a CA-capable leaf must never trust another issued leaf.
        if client.sock.getpeercert(binary_form=True) != pin.der:
            raise ssl.SSLCertVerificationError("Mail certificate changed")
    except Exception:
        disconnect(client, protocol)
        raise
    return client


def inspect_certificate(protocol, server, *, timeout, ips):
    """Unauthenticated inspection only. No credentials or mailbox operations."""
    from shared.tls_pinning import fingerprint_sha256

    target = endpoint(server, protocol)
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.check_hostname = False
    context.verify_mode = ssl.CERT_NONE
    client = _connect(protocol, target, context, timeout, ips)
    try:
        der = client.sock.getpeercert(binary_form=True)
        return {
            "protocol": protocol,
            "fingerprint": fingerprint_sha256(der),
            "pin": {**target, "certificate": TlsPin(der).wire},
        }
    finally:
        disconnect(client, protocol)
