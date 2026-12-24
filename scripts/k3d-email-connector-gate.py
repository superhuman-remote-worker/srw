#!/usr/bin/env python3
"""Interrupt the deployed email tool after SMTP acceptance in local k3d.

Run with --run --confirm LOCAL-K3D-DISPOSABLE against a healthy Tilt release.
The test owns one synthetic user, grant, connector, leased job, secret and
disposable pods. There is no model call or upstream SMTP relay. The job
fixture uses the orchestrator's credential store and runtime actor issuer.
"""

from __future__ import annotations

import argparse
import json
import secrets
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path
from uuid import uuid4

HERE = Path(__file__).with_name("mail_gate")
KUBE = ["kubectl", "--context", "k3d-srw", "-n", "srw"]


def kube(*args, data=None, check=True):
    # Request data may contain the one-time actor credential. Use stdin,
    # never arguments, and never echo a failed command or its inputs.
    result = subprocess.run(
        [*KUBE, *args],
        input=json.dumps(data) if data is not None else None,
        capture_output=True,
        text=True,
        timeout=140,
    )
    if result.returncode and check:
        raise RuntimeError(
            f"kubectl {args[0]} {args[1]} failed (exit {result.returncode})"
        )
    return result.stdout.strip()


def deployment(name):
    return json.loads(kube("get", "deploy", name, "-ojson"))["spec"]["template"][
        "spec"
    ]["containers"][0]


def create(kind, name, **fields):
    kube(
        "create",
        "-f",
        "-",
        data={"apiVersion": "v1", "kind": kind, "metadata": {"name": name}, **fields},
    )


def remove(kind, name):
    kube("delete", kind, name, "--ignore-not-found", "--wait=true", "--timeout=45s")


class MailGate:
    def __init__(self):
        self.tag = "mailgate-" + secrets.token_hex(8)
        self.server = self.tag + "-server"
        self.identity = {"marker": self.tag, "job": str(uuid4()), "user": str(uuid4())}
        self.image = deployment("srw-agent-stateless")["image"]
        if not self.image.startswith("srw-registry:5000/srw-agent:tilt-"):
            raise RuntimeError("The local Tilt agent image is required")
        self.auth = next(
            e
            for e in deployment("srw-orchestrator")["env"]
            if e["name"] == "MCP_INTERNAL_KEY"
        )
        if "secretKeyRef" not in self.auth.get("valueFrom", {}):
            raise RuntimeError(
                "Expected the internal service key from a Secret reference"
            )

    def database(self, action, **fields):
        raw = kube(
            "exec",
            "-i",
            "deploy/srw-orchestrator",
            "-c",
            "orchestrator",
            "--",
            "python",
            "-c",
            (HERE / "fixture.py").read_text(),
            data=[action, {**self.identity, **fields}],
        )
        return json.loads(raw.splitlines()[-1])

    def pod(self, stack, name, *containers):
        create(
            "Pod",
            name,
            spec={
                "restartPolicy": "Never",
                "activeDeadlineSeconds": 450,
                "automountServiceAccountToken": False,
                "terminationGracePeriodSeconds": 1,
                "containers": containers,
            },
        )
        stack.callback(remove, "pod", name)
        kube("wait", "--for=condition=Ready", "pod/" + name, "--timeout=100s")

    def sink(self, *cmd):
        return kube("exec", self.server, "-c", "sink", "--", *cmd)

    def start(self, stack):
        password = secrets.token_hex(24)
        create("Secret", self.tag, stringData={"password": password})
        stack.callback(remove, "secret", self.tag)
        env = [
            {
                "name": "USER_PASSWORD",
                "valueFrom": {"secretKeyRef": {"name": self.tag, "key": "password"}},
            }
        ]
        self.pod(
            stack,
            self.server,
            {
                "name": "dovecot",
                "image": "dovecot/dovecot:2.4.5",
                "imagePullPolicy": "IfNotPresent",
                "env": env,
            },
            {
                "name": "sink",
                "image": self.image,
                "command": ["python", "-c", (HERE / "sink.py").read_text()],
                "env": env,
            },
        )
        ip = json.loads(kube("get", "pod", self.server, "-ojson"))["status"]["podIP"]
        for _ in range(45):
            if (
                self.sink("sh", "-c", "if test -f /tmp/mail/ready;then echo ready;fi")
                == "ready"
            ):
                break
            time.sleep(1)
        else:
            raise RuntimeError("The SMTP sink did not start")
        self.credentials = {
            "backend": "imap_smtp",
            "password": password,
            "username": "robot@example.test",
        }
        self.config = {
            "access": "send",
            "unattended_send": True,
            "recipient_allowlist": ["recipient@example.test"],
            "folders": ["INBOX"],
            "tls_pins": {},
        }
        for protocol, port in [("imap", 31993), ("smtp", 2465)]:
            server = {"host": ip, "port": port, "security": "ssl"}
            self.credentials[protocol] = server
            cert = self.sink("base64", "-w0", "/tmp/mail/" + protocol + ".der")
            self.config["tls_pins"][protocol] = {**server, "certificate": cert}
        stack.callback(self.database, "drop")
        self.config["connector_id"] = self.database(
            "init", credentials=self.credentials, config=self.config
        )

    def deliveries(self):
        return json.loads(
            self.sink("python", "-c", (HERE / "deliveries.py").read_text())
        )

    def worker(self, stack, suffix):
        name = self.tag + "-" + suffix
        self.pod(
            stack,
            name,
            {
                "name": "agent",
                "image": self.image,
                "command": ["sleep", "440"],
                "env": [self.auth],
            },
        )
        return name

    def send(self, name, subject, pause):
        return kube(
            "exec",
            "-i",
            name,
            "--",
            "python",
            "-c",
            (HERE / "worker.py").read_text(),
            data={
                "config": self.config,
                "credentials": self.credentials,
                "token": self.database("token"),
                "pause": pause,
                "subject": subject,
            },
        )

    def interrupt(self, subject, saved_copy, number):
        # The inner stack removes the pod while the exec is waiting at the
        # barrier. Leave the independent server and submission table alive.
        with ThreadPoolExecutor(max_workers=1) as pool:
            with ExitStack() as original:
                name = self.worker(original, "before")
                response = pool.submit(self.send, name, subject, True)
                for _ in range(70):
                    if response.done():
                        response.result()
                        raise RuntimeError("Tool returned before SMTP acceptance")
                    if (
                        kube(
                            "exec",
                            name,
                            "--",
                            "sh",
                            "-c",
                            "if test -f /tmp/accepted;then echo accepted;fi",
                        )
                        == "accepted"
                    ):
                        break
                    time.sleep(0.75)
                else:
                    raise RuntimeError("Timed out waiting for SMTP acceptance")
                rows = self.database("rows")
                mid = rows[-1]["message_id"]
                assert len(rows) == number and rows[-1]["state"] == "submitting"
                accepted, sent = self.deliveries()
                assert len(accepted) == number and accepted.count(mid) == 1
                assert sent.count(mid) == int(saved_copy)
                print(
                    f"{subject} — SMTP 250, one delivery, {sent.count(mid)} Sent copies, submission still open",
                    flush=True,
                )
            assert response.exception(timeout=20) is not None

        with ExitStack() as replacement:
            result = self.send(self.worker(replacement, "after"), subject, False)
            expected = "Already in Sent" if saved_copy else "Delivery unknown"
            assert expected in result, "The replacement reported an unexpected result"
            after = self.database("rows")
            assert len(after) == number and after[-1]["message_id"] == mid
            assert after[-1]["state"] == ("sent" if saved_copy else "unknown")
            assert self.deliveries() == [accepted, sent]
            print(
                f"Replacement recorded {after[-1]['state']}. Delivery count stayed at one.",
                flush=True,
            )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", action="store_true")
    parser.add_argument("--confirm")
    args = parser.parse_args()
    if not args.run:
        print(__doc__)
        return
    if not __debug__ or args.confirm != "LOCAL-K3D-DISPOSABLE":
        parser.error("Use normal Python assertions and --confirm LOCAL-K3D-DISPOSABLE")
    if (
        subprocess.check_output(
            ["kubectl", "config", "current-context"], text=True
        ).strip()
        != "k3d-srw"
    ):
        parser.error("Select k3d-srw before running this local test")
    gate = MailGate()
    print(gate.tag, gate.image, gate.identity["job"], flush=True)
    with ExitStack() as stack:
        gate.start(stack)
        gate.interrupt("Saved copy", True, 1)
        gate.interrupt("No copy", False, 2)
    print("Both cases passed and fixtures were removed.")


if __name__ == "__main__":
    main()
