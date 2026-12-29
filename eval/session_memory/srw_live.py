"""SRW's side: real sessions on a local k3d cluster, through the public API.

Only for ``https://localhost`` and the disposable ``k3d-srw`` context. A run
makes one project of its own; ``close()`` ends its sessions and deletes it.
"""

import hashlib
import json
import os
import secrets
import subprocess
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

import httpx

SERVER = "https://localhost"
KUBECTL = ["kubectl", "--context=k3d-srw", "-n", "srw"]


def psql(
    sql: str,
    *,
    pod: str = "srw-postgres-0",
    container: str = "postgres",
    database: str = "srw",
) -> str:
    done = subprocess.run(
        [
            *KUBECTL,
            "exec",
            "-i",
            pod,
            "-c",
            container,
            "--",
            "psql",
            "-U",
            "postgres",
            "-d",
            database,
            "-At",
            "-v",
            "ON_ERROR_STOP=1",
        ],
        input=sql,
        capture_output=True,
        text=True,
        timeout=60,
    )
    if done.returncode:
        raise RuntimeError(done.stderr.strip()[-400:])
    return done.stdout.strip()


def new_person(name: str) -> str:
    """A person of this run's own, for what SRW keeps per person."""
    user, home, email = uuid.uuid4(), uuid.uuid4(), f"{name}@example.invalid"
    psql(
        "BEGIN;"
        f"INSERT INTO projects (id, name, description, is_default) VALUES ('{home}', '{name}-home', 'Default project', true);"
        "INSERT INTO users (id, display_name, email, preferred_username, keycloak_sub, is_admin, is_approved, default_project_id) "
        f"VALUES ('{user}', 'Tessa Marlow', '{email}', '{name}', '{uuid.uuid4()}', true, true, '{home}');"
        f"INSERT INTO project_members (project_id, user_id, role) VALUES ('{home}', '{user}', 'owner');"
        "COMMIT;"
    )
    return email


class Srw:
    def __init__(
        self, model: str, *, admin: str = "admin@localhost", config: dict | None = None
    ):
        self.run_id = "sessmem-" + secrets.token_hex(4)
        if os.environ.get("SESSION_MEMORY_EVAL_OWN_PERSON"):
            admin = new_person(self.run_id)
        self.model = model
        token = "ak_" + secrets.token_urlsafe(32)
        digest = hashlib.sha256(token.encode()).hexdigest()
        self.user = psql(
            "INSERT INTO auth_tokens (user_id, name, token_hash, token_prefix, kind, scope, scopes, expires_at) "
            f"SELECT id, '{self.run_id}', '{digest}', 'ak_gate', 'api', 'user', ARRAY['admin', 'memory:read', 'memory:write']::text[], "
            f"now() + interval '6 hours' FROM users WHERE email = '{admin}' RETURNING user_id;"
        ).splitlines()[0]
        self.http = httpx.Client(
            base_url=SERVER,
            verify=False,
            timeout=90,
            headers={"Authorization": f"Bearer {token}"},
            limits=httpx.Limits(max_connections=20),
        )
        self.threads: list[str] = []
        self.lock = threading.Lock()
        self.project = self.api(
            "POST", "/api/projects", json={"name": self.run_id, "user_id": self.user}
        )["id"]
        # Every session of the run starts as this one (a project's memory).
        self.memory = os.environ.get("SESSION_MEMORY_EVAL_AS")
        if self.memory:
            self.api(
                "POST",
                f"/api/projects/{self.project}/memories",
                json={"name": self.memory},
            )
        self.expert = str(
            self.api(
                "POST",
                "/api/experts",
                json={
                    "name": self.run_id,
                    "display_name": self.run_id,
                    "expert_type": "session",
                    "config": config or {},
                },
            )["id"]
        )

    def api(self, method: str, path: str, **kw) -> dict:
        for _ in range(20):
            try:
                reply = self.http.request(method, path, **kw)
            except httpx.TransportError as error:
                if method != "GET" and not isinstance(error, httpx.ConnectError):
                    raise  # it may have arrived: a second message would be a second turn
                time.sleep(3)
                continue
            if reply.status_code in (502, 503, 504) or "json" not in reply.headers.get(
                "content-type", ""
            ):
                time.sleep(3)
                continue
            if reply.status_code >= 300:
                raise RuntimeError(
                    f"{method} {path} -> {reply.status_code}: {reply.text[:300]}"
                )
            return reply.json()
        raise RuntimeError(f"{method} {path}: no JSON answer")

    def load(self, notes: list[dict]) -> None:
        """The notes, each as its own Markdown file in the project's knowledge base."""

        def put(note: dict) -> None:
            head = {
                "title": note["title"],
                "description": note["description"],
                "tags": ["memory", note["type"]],
            }
            text = (
                "---\n"
                + "".join(
                    f"{k}: {json.dumps(v, ensure_ascii=False)}\n"
                    for k, v in head.items()
                )
                + "---\n\n"
                + note["body"]
            )
            for attempt in range(5):
                try:
                    self.api(
                        "PUT",
                        f"/api/knowledge/bases/{self.project}/files/knowledge/{note['name']}.md",
                        content=text.encode(),
                        headers={"Content-Type": "text/markdown"},
                    )
                    return
                except RuntimeError:
                    if attempt == 4:
                        raise
                    time.sleep(1)

        with ThreadPoolExecutor(4) as pool:
            list(pool.map(put, notes))
        for _ in range(200):  # the embedding service may be away for minutes
            base = self.api("GET", f"/api/knowledge/bases/{self.project}")
            state = json.dumps(base)
            pending = psql_vector_pending(self.project)
            if pending == 0:
                return
            time.sleep(2)
        raise RuntimeError(f"notes without vectors: {pending}; {state[:300]}")

    def open(self, title: str) -> str:
        made = self.api(
            "POST",
            "/api/persistent/threads",
            json={
                "title": f"{self.run_id} {title}",
                "project_id": self.project,
                "model": self.model,
                "expert": self.expert,
                "permission_mode": "autonomous",
                "config_override": {"workspace": {"backend": "none"}},
                **({"memory": self.memory} if self.memory else {}),
            },
        )
        thread = str(made.get("thread_id") or made.get("id") or made["thread"]["id"])
        with self.lock:
            self.threads.append(thread)
        return thread

    def say(self, thread: str, text: str, timeout: int = 300) -> dict:
        started = time.time()
        before = len(self.messages(thread))
        self.api(
            "POST", f"/api/persistent/threads/{thread}/input", json={"content": text}
        )
        while time.time() - started < timeout:
            new = self.messages(thread)[before:]
            answers = [
                m
                for m in new
                if m["role"] in ("ai", "assistant")
                and not m.get("tool_calls")
                and (m.get("content") or "").strip()
            ]
            if answers:
                calls = [
                    f"{c.get('name')}({json.dumps(c.get('args') or c.get('arguments') or {}, ensure_ascii=False)[:160]})"
                    for m in new
                    for c in (m.get("tool_calls") or [])
                ]
                said = [
                    m["content"].strip()
                    for m in new
                    if m["role"] in ("ai", "assistant")
                    and (m.get("content") or "").strip()
                ]
                return {
                    "answer": "\n\n".join(said),
                    "calls": calls,
                    "session": thread,
                    "seconds": round(time.time() - started, 1),
                    "error": None,
                }
            time.sleep(1)
        return {
            "answer": "",
            "calls": [],
            "session": thread,
            "seconds": timeout,
            "error": "no answer in time",
        }

    def messages(self, thread: str) -> list[dict]:
        found = self.api("GET", f"/api/persistent/threads/{thread}/messages")[
            "messages"
        ]
        for message in found:
            if isinstance(message.get("tool_calls"), str):
                message["tool_calls"] = json.loads(message["tool_calls"] or "[]")
        return found

    def ask(self, text: str) -> dict:
        thread = self.open(text[:40])
        result = self.say(thread, text)
        spent = psql(
            f"SELECT coalesce(sum((metrics->>'input_tokens')::bigint), 0) FROM thread_messages WHERE thread_id = '{thread}' AND role = 'ai';"
        )
        return {**result, "input_tokens": int(spent or 0)}

    def revoke(self) -> None:
        psql(
            f"UPDATE auth_tokens SET revoked_at = now() WHERE name = '{self.run_id}';"
            "UPDATE users SET is_admin = false, is_approved = false "
            f"WHERE email = '{self.run_id}@example.invalid';"
        )

    def close(self, revoke: bool = True) -> None:
        def end(thread: str) -> None:
            try:
                self.http.delete(
                    f"/api/persistent/threads/{thread}?permanent=true&force=true"
                )
            except httpx.HTTPError:
                pass

        with ThreadPoolExecutor(6) as pool:
            list(pool.map(end, self.threads))
        for _ in range(
            3
        ):  # a session that just ended still holds its project for a moment
            gone = self.http.delete(f"/api/projects/{self.project}")
            if gone.status_code != 409:
                break
            time.sleep(1)
        self.http.delete(f"/api/experts/{self.expert}")
        if gone.status_code >= 300:
            print("project", self.project, "is still there:", gone.text[:200])
        if revoke:
            self.revoke()


def psql_vector_pending(project: str) -> int:
    return int(
        psql(
            f"SELECT count(*) FROM knowledge_index WHERE kb_id = '{project}' AND path IS NOT NULL AND embedding IS NULL;",
            pod="srw-pgvector-0",
            container=VECTOR_CONTAINER,
            database=VECTOR_DB,
        )
        or 0
    )


VECTOR_CONTAINER, VECTOR_DB = "pgvector", "srw_vector"


def sweep() -> int:
    """End the sessions and delete the projects and experts that a killed run left behind."""
    person = Srw("none")
    # a run that is still going is younger than this
    mine = "SELECT id FROM projects WHERE name LIKE 'sessmem-%' AND NOT is_default AND created_at < now() - interval '40 minutes'"
    left = psql(f"{mine};").splitlines()
    person.threads = psql(
        f"SELECT id FROM threads WHERE project_id IN ({mine});"
    ).splitlines()
    person.close(revoke=False)
    for project in left:
        if project != person.project:
            print(person.http.delete(f"/api/projects/{project}").text[:120])
    old = "name LIKE 'sessmem-%' AND created_at < now() - interval '40 minutes'"
    for expert in psql(f"SELECT id FROM experts WHERE {old};").splitlines():
        person.http.delete(f"/api/experts/{expert}")
    psql(
        f"UPDATE auth_tokens SET revoked_at = now() WHERE {old} AND revoked_at IS NULL;"
    )
    person.revoke()
    return len(left)


if __name__ == "__main__":
    print("removed", sweep(), "projects")
