"""SMTP test sink and local Dovecot companion for the k3d mail gate. No upstream or delivery routes."""

import base64
import email
import imaplib
import os
import secrets
import socketserver
import ssl
import subprocess
import time
from email import policy
from pathlib import Path

p = Path("/tmp/mail")
p.mkdir(mode=0o700, exist_ok=True)
password = os.environ["USER_PASSWORD"]
user = "robot@example.test"
for _ in range(45):
    try:
        box = imaplib.IMAP4_SSL("127.0.0.1", 31993, timeout=4)
        box.login(user, password)
        break
    except OSError:
        time.sleep(1)
else:
    raise SystemExit("Dovecot did not start")
(p / "imap.der").write_bytes(box.sock.getpeercert(binary_form=True))
box.create("Sent")
box.logout()
subprocess.run(
    [
        "openssl",
        "req",
        "-x509",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-days",
        "1",
        "-subj",
        "/CN=smtp.example.test",
        "-out",
        str(p / "cert.pem"),
        "-keyout",
        str(p / "key.pem"),
    ],
    check=True,
    capture_output=True,
)
tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
tls.load_cert_chain(p / "cert.pem", p / "key.pem")
(p / "smtp.der").write_bytes(ssl.PEM_cert_to_DER_cert((p / "cert.pem").read_text()))


class Sink(socketserver.StreamRequestHandler):
    def handle(self):
        def reply(msg):
            self.wfile.write(msg.encode() + b"\r\n")

        reply("220 sink.example.test ESMTP")
        auth = False
        while raw := self.rfile.readline(2048):
            line = raw.decode("ascii").strip()
            verb = line.split()[0].upper()
            if verb in ("HELO", "EHLO"):
                reply("250-sink.example.test\r\n250 AUTH PLAIN")
            elif verb == "QUIT":
                reply("221 bye")
                return
            elif verb == "AUTH":
                auth = secrets.compare_digest(
                    base64.b64decode(line.split()[2]),
                    b"\0" + user.encode() + b"\0" + password.encode(),
                )
                reply("235 ok" if auth else "535 authentication failed")
            elif not auth:
                reply("530 authentication required")
            elif verb == "MAIL":
                reply("250 ok")
            elif verb == "RCPT":
                reply(
                    "250 ok"
                    if line.lower() == "rcpt to:<recipient@example.test>"
                    else "550 local recipient only"
                )
            elif verb == "DATA":
                reply("354 ready")
                chunks = []
                while b := self.rfile.readline(65536):
                    if b == b".\r\n":
                        break
                    if len(chunks) >= 128:
                        return
                    chunks.append(b[1:] if b.startswith(b"..") else b)
                body = b"".join(chunks)
                message = email.message_from_bytes(body, policy=policy.default)
                with (p / "accepted").open("a") as f:
                    f.write(str(message["Message-ID"]) + "\n")
                if message["Subject"] == "Saved copy":
                    with imaplib.IMAP4_SSL("127.0.0.1", 31993, timeout=5) as conn:
                        conn.login(user, password)
                        assert conn.append("Sent", None, None, body)[0] == "OK"
                reply("250 accepted")
            else:
                reply("502 not supported")


with socketserver.ThreadingTCPServer(("0.0.0.0", 2465), Sink) as s:
    s.socket = tls.wrap_socket(s.socket, server_side=True)
    (p / "ready").touch()
    s.serve_forever()
