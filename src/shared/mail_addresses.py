"""One interpretation of a mailbox for MIME composition and send policy."""

import re
from email.headerregistry import Address
from email import policy
from email.parser import Parser

import idna


def ascii_domain(domain: str) -> str:
    try:
        value = idna.encode(domain, uts46=True, std3_rules=True).decode("ascii").lower()
    except idna.IDNAError:
        raise ValueError("Invalid mail domain") from None
    if "." not in value or value.endswith("."):
        raise ValueError("Expected a complete mail domain")
    return value


def addresses(value: str) -> list[Address]:
    """Parse all mailboxes. Never silently discard a malformed list member."""
    if not isinstance(value, str) or re.search(r"[\x00-\x1f\x7f]", value):
        raise ValueError("Invalid email address")
    header = Parser(policy=policy.default).parsestr("To: " + value + "\n\n")["To"]
    if (
        header.defects
        or not header.addresses
        or any(g.display_name is not None for g in header.groups)
    ):
        raise ValueError("Invalid email address")
    result = []
    for address in header.addresses:
        if (
            not address.username
            or not address.username.isascii()
            or any(
                ord(ch) < 32 or ord(ch) == 127
                for ch in address.display_name + address.username
            )
        ):
            raise ValueError("Invalid email address or unsupported SMTPUTF8 local part")
        result.append(
            Address(
                address.display_name, address.username, ascii_domain(address.domain)
            )
        )
    return result


def address(value: str) -> Address:
    parsed = addresses(value)
    if len(parsed) != 1:
        raise ValueError("Expected one email address")
    return parsed[0]


def recipient_rule(value: str) -> str:
    if "@" not in value or value.startswith("@"):
        return "@" + ascii_domain(value.removeprefix("@"))
    parsed = address(value)
    if parsed.display_name or "<" in value or ">" in value:
        raise ValueError("Use a bare email address")
    return parsed.addr_spec.lower()


def permitted(recipient: str, rules: list[str], *, everyone: bool = False) -> bool:
    target = address(recipient)
    if everyone and "*" in rules:
        return True
    for value in rules:
        try:
            if recipient_rule(value) in {target.addr_spec.lower(), "@" + target.domain}:
                return True
        except ValueError:
            continue  # Malformed legacy entries grant no permission.
    return False
