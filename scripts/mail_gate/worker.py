"""Execute the shipped tool in a disposable pod of the deployed agent image."""

import json
import os
import sys
import time
from pathlib import Path

from agent.tools.context import ToolContext
from agent.tools.email.connection import EmailConnection
from agent.tools.email.tools import create_email_tools
from shared.runtime_actor import RuntimeActorContext

args = json.load(sys.stdin)
conn = EmailConnection(args["credentials"], args["config"])
os.environ["ORCHESTRATOR_URL"] = "http://srw-orchestrator.srw.svc.cluster.local:8085"
# Where a job has its credential: on the context, not on the client.
ctx = ToolContext(
    datasources={"email": conn},
    workspace_manager=None,
    runtime_actor=RuntimeActorContext.from_payload(args["actor"]),
)
if args["pause"]:
    # Hold the driver exactly between the real SMTP 250 and local state update.
    original = conn.open_smtp

    def open_smtp():
        smtp = original()
        send = smtp.send_message

        def hold(msg, **kwargs):
            if send(msg, **kwargs):
                raise RuntimeError("Unexpected SMTP refusal")
            Path("/tmp/accepted").touch()
            time.sleep(300)
            raise TimeoutError

        smtp.send_message = hold
        return smtp

    conn.open_smtp = open_smtp
tool = next(t for t in create_email_tools(ctx) if t.name == "email_send")
print(
    tool.invoke(
        {
            "subject": args["subject"],
            "body": "Synthetic k3d interruption check.",
            "to": ["recipient@example.test"],
        }
    ),
    flush=True,
)
