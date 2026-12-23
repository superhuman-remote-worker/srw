"""Read the sink's acceptance log and Dovecot Sent folder independently."""

import email
import imaplib
import json
import os
from pathlib import Path

with imaplib.IMAP4_SSL("127.0.0.1", 31993, timeout=5) as conn:
    conn.login("robot@example.test", os.environ["USER_PASSWORD"])
    conn.select("Sent", readonly=True)
    ids = conn.uid("search", None, "ALL")[1][0].split()
    copies = [
        email.message_from_bytes(conn.uid("fetch", uid, "(BODY.PEEK[])")[1][0][1])[
            "Message-ID"
        ]
        for uid in ids
    ]
    print(json.dumps([Path("/tmp/mail/accepted").read_text().splitlines(), copies]))
