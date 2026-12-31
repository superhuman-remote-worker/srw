#!/usr/bin/env python3
"""Local k3d gate for the session search (knowledge-base/knowledge/features/
session_search.md, WP 5).

Proves the search and the opening at a message against the running
orchestrator and Cockpit. Everything is made by SQL and ended, so no agent and
no model runs:

* people    U and V, members with a personal access token each, and the admin
            signed in through scripts/k3d_gate_oauth.py;
* sessions  U has 60, the oldest with a message that holds the gate's words;
            the admin has one of 70 turns whose fifth holds them, deep in a
            long message, and one with a 200-character title; V has one, and
            one belongs to nobody;
* the API   U finds the session that the first page of the list does not
            hold, and nothing of anybody else; all pages together hold each
            session once; the admin finds everyone else's on "All data" and is
            refused with X-Admin-View-As: user; the jobs search takes the
            words in any order; the time of a search over everybody;
* browser   Python Playwright as the admin, in both view modes, on a desktop,
            a phone and in German: Ctrl K, type, Enter, and the words stand on
            the screen; another person's session opens at its message; ⌘K is
            for a Mac; the inbox and Settings. Screenshots into --shots.

Without ``--run --confirm LOCAL-K3D-DISPOSABLE`` it prints this text and
touches nothing. What it makes is named with the gate id and removed at the
end: sessions and tokens deleted, users suspended, the admin's preference put
back. Run it from the repository root with the repository venv:

    .venv/bin/python scripts/k3d-session-search-gate.py --run \\
        --confirm LOCAL-K3D-DISPOSABLE [--shots DIR] [--skip-browser] [--keep]
"""

from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import re
import secrets
import ssl
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path
from typing import Any

LOCAL_CONFIRMATION = "LOCAL-K3D-DISPOSABLE"
LOCAL_CONTEXT = "k3d-srw"
LOCAL_NAMESPACE = "srw"
BASE_URL = "https://localhost"
_GATE_ID = re.compile(r"^ssg-[0-9a-f]{8}$")
PAT_SCOPES = ("jobs:read", "chat:read")
VIEW_AS_USER = {"X-Admin-View-As": "user"}

#: (label, width, height, touch, locale)
SIZES = (
    ("desktop", 1440, 900, False, "en-US"),
    ("phone", 390, 844, True, "en-US"),
    ("phone-de", 390, 844, True, "de-DE"),
)

#: A searched word that stands on the screen: the text of every node in the
#: conversation is read, and the box of the match compared with the scroller's.
WORD_ON_SCREEN = """(word) => {
  const room = document.querySelector('.messages')?.getBoundingClientRect();
  if (!room) return null;
  const walker = document.createTreeWalker(document.querySelector('.messages'), NodeFilter.SHOW_TEXT);
  for (let node = walker.nextNode(); node; node = walker.nextNode()) {
    const at = node.data.toLowerCase().indexOf(word);
    if (at < 0) continue;
    const range = document.createRange();
    range.setStart(node, at);
    range.setEnd(node, at + word.length);
    const box = range.getBoundingClientRect();
    if (box.height && box.top >= room.top && box.bottom <= Math.min(room.bottom, innerHeight))
      return Math.round((box.top - room.top) / room.height * 100);
  }
  return null;
}"""


def sql_literal(value: Any) -> str:
    if value is None:
        return "NULL"
    text = str(value)
    if "\x00" in text:
        raise ValueError("NUL in a SQL literal")
    return "'" + text.replace("'", "''") + "'"


def parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--run", action="store_true")
    p.add_argument("--confirm", default="")
    p.add_argument("--context", default=LOCAL_CONTEXT)
    p.add_argument("--namespace", default=LOCAL_NAMESPACE)
    p.add_argument("--admin-user", default="test")
    p.add_argument("--admin-password", default="srw-k3d-dev-test")
    p.add_argument("--gate-id", default="")
    p.add_argument("--cockpit", default="", help="serve the Cockpit from this build")
    p.add_argument("--shots", default="", help="screenshots (default: a new folder)")
    p.add_argument("--skip-browser", action="store_true")
    p.add_argument("--keep", action="store_true", help="leave the fixtures")
    return p


def refusal(args: argparse.Namespace) -> str | None:
    if args.context != LOCAL_CONTEXT:
        return f"--context must be {LOCAL_CONTEXT}"
    if args.namespace != LOCAL_NAMESPACE:
        return f"--namespace must be {LOCAL_NAMESPACE}"
    if args.run and args.confirm != LOCAL_CONFIRMATION:
        return f"--run needs --confirm {LOCAL_CONFIRMATION}"
    if args.confirm and not args.run:
        return "--confirm without --run"
    if args.gate_id and not _GATE_ID.match(args.gate_id):
        return "--gate-id looks like ssg-<8 hex digits>"
    if args.cockpit and not (Path(args.cockpit) / "index.html").is_file():
        return "--cockpit is no Cockpit build: it has no index.html"
    return None


class Gate:
    def __init__(self, args: argparse.Namespace):
        self.args = args
        self.gate_id = args.gate_id or "ssg-" + secrets.token_hex(4)
        # Words nobody else on this cluster has written.
        mark = self.gate_id.removeprefix("ssg-")
        self.first, self.second = f"wo{mark}", f"zw{mark}"
        self.kubectl = ("kubectl", "--context", args.context, "-n", args.namespace)
        self.results: list[tuple[str, bool]] = []
        self.tls = ssl.create_default_context()
        self.tls.check_hostname = False
        self.tls.verify_mode = ssl.CERT_NONE
        self.shots = Path(args.shots or tempfile.mkdtemp(prefix=f"{self.gate_id}-"))
        self.people: dict[str, dict[str, str]] = {}
        self.threads: list[str] = []
        self.rows: list[str] = []
        self.admin = self.admin_id = ""
        self.view_mode: str | None = None

    # -- plumbing ---------------------------------------------------------
    def psql(self, sql: str) -> str:
        done = subprocess.run(
            [*self.kubectl, "exec", "-i", "srw-postgres-0", "-c", "postgres", "--"]
            + ["psql", "-U", "postgres", "-d", "srw", "-At", "-v", "ON_ERROR_STOP=1"],
            input=sql,
            capture_output=True,
            text=True,
            timeout=120,
        )
        if done.returncode:
            raise RuntimeError(done.stderr.strip())
        return done.stdout.strip()

    def call(
        self,
        token: str,
        method: str,
        path: str,
        body: Any = None,
        headers: dict[str, str] | None = None,
    ) -> tuple[int, Any]:
        request = urllib.request.Request(
            BASE_URL + path,
            data=json.dumps(body).encode() if body is not None else None,
            method=method,
            headers={
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/json",
                **(headers or {}),
            },
        )
        try:
            with urllib.request.urlopen(request, context=self.tls, timeout=60) as r:
                status, raw = r.status, r.read()
        except urllib.error.HTTPError as error:
            status, raw = error.code, error.read()
        try:
            return status, json.loads(raw) if raw else None
        except ValueError:
            # The Cockpit's page, while the orchestrator restarts.
            return status, {"not_json": raw.decode(errors="replace")[:200]}

    def search(self, token: str, query: str, scope: str = "mine", **extra: Any) -> Any:
        return self.call(
            token,
            "POST",
            "/api/sessions/search",
            {"query": query, "scope": scope, "limit": 100},
            **extra,
        )

    def check(self, name: str, ok: bool, detail: Any = "") -> None:
        self.results.append((name, ok))
        print(f"{'PASS' if ok else 'FAIL'}  {name}{'' if ok else f'  {detail}'}")

    def admin_token(self) -> str:
        script = Path(__file__).with_name("k3d_gate_oauth.py")
        spec = importlib.util.spec_from_file_location("k3d_gate_oauth", script)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module.access_token(
            self.args.admin_user, self.args.admin_password, kubectl=self.kubectl
        )

    # -- fixtures ---------------------------------------------------------
    def make_person(self, tag: str) -> dict[str, str]:
        person = {
            "id": str(uuid.uuid4()),
            "project": str(uuid.uuid4()),
            "name": f"{self.gate_id}-{tag}",
            "token": "ak_" + secrets.token_urlsafe(32),
        }
        digest = hashlib.sha256(person["token"].encode()).hexdigest()
        scopes = "ARRAY[" + ",".join(map(sql_literal, PAT_SCOPES)) + "]::text[]"
        lit = sql_literal
        self.psql(
            "BEGIN;\n"
            f"INSERT INTO projects (id, name, is_default) VALUES ({lit(person['project'])}, {lit(person['name'])}, true);\n"
            "INSERT INTO users (id, display_name, email, preferred_username, keycloak_sub, is_approved, default_project_id) VALUES "
            f"({lit(person['id'])}, {lit(person['name'])}, {lit(person['name'] + '@example.invalid')}, {lit(person['name'])}, {lit(uuid.uuid4())}, true, {lit(person['project'])});\n"
            f"INSERT INTO project_members (project_id, user_id, role) VALUES ({lit(person['project'])}, {lit(person['id'])}, 'owner');\n"
            "INSERT INTO auth_tokens (user_id, name, token_hash, token_prefix, kind, scope, scopes, expires_at) VALUES "
            f"({lit(person['id'])}, {lit(person['name'])}, {lit(digest)}, 'ak_gate', 'api', 'user', {scopes}, now() + interval '1 hour');\n"
            "COMMIT;\n"
        )
        return person

    def make_session(
        self, owner: str | None, title: str, messages: list[str], days_ago: float
    ) -> str:
        """The SQL of an ended session, for setup() to run; the messages alternate
        between user and agent."""
        thread, lit = str(uuid.uuid4()), sql_literal
        self.threads.append(thread)
        start = f"now() - interval '{days_ago} days'"
        rows = ",\n".join(
            f"({lit(thread)}, {lit('ai' if i % 2 else 'human')}, {lit(text)}, {i // 2 + 1}, {start} + interval '{i} seconds')"
            for i, text in enumerate(messages)
        )
        self.rows.append(
            "INSERT INTO threads (id, user_id, title, status, ended_at, created_at, last_activity, total_turns) VALUES "
            f"({lit(thread)}, {lit(owner)}, {lit(title)}, 'ended', now(), {start}, now(), {(len(messages) + 1) // 2});\n"
            f"INSERT INTO thread_messages (thread_id, role, content, turn_number, created_at) VALUES\n{rows};\n"
        )
        return thread

    def setup(self) -> None:
        self.people = {tag: self.make_person(tag) for tag in ("u", "v")}
        status, me = self.call(self.admin, "GET", "/api/auth/me")
        self.admin_id = str(((me or {}).get("user") or {}).get("id") or "")
        status, preferences = self.call(self.admin, "GET", "/api/settings/preferences")
        if not self.admin_id or status != 200:
            raise RuntimeError(f"cannot read the admin's account: {status}")
        self.view_mode = preferences.get("admin_view_mode") or "all"

        both = f"Please look at the {self.first} and then at the {self.second}."
        filler = "A sentence that fills the page and says nothing at all. " * 12
        u, v = self.people["u"]["id"], self.people["v"]["id"]
        self.old = self.make_session(u, f"{self.gate_id} old", [both, "Done."], 400)
        for i in range(59):
            self.make_session(u, f"{self.gate_id} filler {i}", ["Hello.", "Hi."], i)
        long = [f"Question {i // 2 + 1}. {filler}" for i in range(140)]
        long[8] = f"{filler * 3}\n\nIn the middle: {both}\n\n{filler * 3}"
        self.long = self.make_session(
            self.admin_id, f"{self.gate_id} seventy turns", long, 200
        )
        wide = f"{self.gate_id} {self.first} {self.second} " + "Rechnungsexport " * 20
        self.wide = self.make_session(self.admin_id, wide[:200], ["Hello.", "Hi."], 100)
        self.theirs = self.make_session(
            v, f"{self.gate_id} of V", [f"{filler}\n\n{both}", "Done."], 300
        )
        self.nobodys = self.make_session(
            None, f"{self.gate_id} of nobody", [both, "Done."], 300
        )
        self.psql("BEGIN;\n" + "".join(self.rows) + "COMMIT;\n")

    # -- the API ----------------------------------------------------------
    def found(self, answer: Any) -> set[str]:
        return {row["id"] for row in (answer or {}).get("sessions") or []}

    def api(self) -> None:
        u = self.people["u"]["token"]
        both = f"{self.second.upper()} {self.first}"
        status, answer = self.search(u, both)
        self.check(
            "a member finds their old session, and nobody else's",
            status == 200 and self.found(answer) == {self.old},
            (status, answer),
        )
        match = (((answer or {}).get("sessions") or [{}])[0]).get("match") or {}
        self.check(
            "the answer names the message and shows the words",
            bool(match.get("message_id"))
            and self.first in match.get("passage", "")
            and self.second in match.get("passage", ""),
            match,
        )
        status, answer = self.search(u, f'"{self.second} {self.first}"')
        self.check(
            "a phrase in the wrong order finds nothing",
            status == 200 and not self.found(answer),
            (status, answer),
        )
        status, answer = self.search(u, both, "others")
        self.check("a member may not search other people", status == 403, status)

        status, answer = self.search(self.admin, both)
        self.check(
            "the admin's own: the title first, then the message",
            [row["id"] for row in (answer or {}).get("sessions") or []]
            == [self.wide, self.long],
            (status, answer),
        )
        started = time.monotonic()
        status, answer = self.search(self.admin, both, "others")
        took = time.monotonic() - started
        self.check(
            "the admin on \"All data\": everyone else's and nobody's",
            self.found(answer) == {self.old, self.theirs, self.nobodys},
            (status, answer),
        )
        self.check(f"… in {took:.2f} s", took < 3, took)
        status, _ = self.search(self.admin, both, "others", headers=VIEW_AS_USER)
        self.check('the admin on "Only my data" may not', status == 403, status)

        self.pages(u)
        listed, jobs = self.call(
            self.admin, "GET", "/api/jobs?limit=5&include_total=false&search=%25"
        )
        status, found = self.call(
            self.admin, "POST", "/api/jobs/search", {"query": "%", "limit": 5}
        )
        self.check(
            "the jobs search takes % as a character, in the address and in the body",
            listed == status == 200
            and [j["id"] for j in found["jobs"]] == [j["id"] for j in jobs["jobs"]]
            and all(
                "%" in (j["description"] or "") + (j["title"] or "")
                for j in found["jobs"]
            ),
            (listed, status),
        )

    def pages(self, token: str) -> None:
        path, seen, sizes = "/api/persistent/threads?limit=25", [], []
        cursor = None
        for _ in range(10):
            status, page = self.call(
                token, "GET", path + (f"&cursor={cursor}" if cursor else "")
            )
            if status != 200:
                break
            seen += [row["id"] for row in page["threads"]]
            sizes.append(len(page["threads"]))
            cursor = page.get("next_cursor")
            if not cursor:
                break
        self.check(
            "the pages hold all 60 sessions once, the old one last",
            len(seen) == len(set(seen)) == 60 and seen[-1] == self.old,
            sizes,
        )

    # -- the browser ------------------------------------------------------
    def set_view(self, mode: str) -> None:
        self.call(
            self.admin, "PATCH", "/api/settings/preferences", {"admin_view_mode": mode}
        )

    def browser(self) -> None:
        from playwright.sync_api import sync_playwright

        with sync_playwright() as playwright:
            chrome = playwright.chromium.launch()
            try:
                state = self.sign_in(chrome)
                for mode in ("all", "me"):
                    self.set_view(mode)
                    for size in SIZES:
                        label = f"{mode}-{size[0]}"
                        context = chrome.new_context(
                            ignore_https_errors=True,
                            service_workers="block",
                            storage_state=state,
                            viewport={"width": size[1], "height": size[2]},
                            has_touch=size[3],
                            is_mobile=size[3],
                            locale=size[4],
                        )
                        page = context.new_page()
                        self.serve_build(page)
                        self.speak(page, size[4])
                        try:
                            self.walk(page, label, mode, touch=size[3])
                        except Exception as error:  # noqa: BLE001 - one pass's trouble is a FAIL
                            page.screenshot(path=self.shots / f"{label}-error.png")
                            self.check(f"browser {label}: ran", False, str(error)[:400])
                        finally:
                            context.close()
            finally:
                chrome.close()

    def serve_build(self, page: Any) -> None:
        """--cockpit: this build's files in place of the ones the cluster has."""
        if not self.args.cockpit:
            return
        root = Path(self.args.cockpit).resolve()

        def answer(route: Any) -> None:
            path = route.request.url.removeprefix(BASE_URL).split("?")[0]
            if path.startswith(("/api/", "/auth", "/ws")) or path == "/assets/env.js":
                route.continue_()
                return
            file = (root / path.lstrip("/")).resolve()
            if root not in file.parents or not file.is_file():
                file = root / "index.html"
            route.fulfill(path=file, headers={"Cache-Control": "no-store"})

        page.route(f"{BASE_URL}/**", answer)

    def speak(self, page: Any, locale: str) -> None:
        """The account's language wins over the browser's; the page alone gets
        another one, the account stays as it is."""

        def answer(route: Any) -> None:
            if route.request.method != "GET":
                route.continue_()
                return
            answered = route.fetch()
            language = "de-DE" if locale == "de-DE" else "en"
            route.fulfill(
                response=answered, json={**answered.json(), "language": language}
            )

        page.route(f"{BASE_URL}/api/settings/preferences", answer)

    def load(self, page: Any, path: str, ready: str) -> None:
        """Go there, three times at most: containers that come and go on this
        machine make Chromium drop its connections (ERR_NETWORK_CHANGED). A
        network of its own ends that: ``pasta --config-net -T 443,<port of the
        cluster's API> -- sh -c '…'``."""
        for left in (2, 1, 0):
            try:
                page.goto(BASE_URL + path, wait_until="domcontentloaded")
                page.locator(ready).first.wait_for(state="attached", timeout=20_000)
                return
            except Exception:  # noqa: BLE001 - the last one counts
                if not left:
                    raise

    def sign_in(self, chrome: Any) -> Any:
        context = chrome.new_context(ignore_https_errors=True, service_workers="block")
        page = context.new_page()
        self.serve_build(page)
        self.load(page, "/", "#username")
        page.locator("#username").fill(self.args.admin_user)
        page.locator("#password").fill(self.args.admin_password)
        page.locator("#kc-login").click()
        page.wait_for_url(re.compile(r"^https://localhost/(?!auth)"), timeout=60_000)
        self.load(page, "/", "app-sidebar")
        state = context.storage_state()
        context.close()
        return state

    def walk(self, page: Any, label: str, mode: str, *, touch: bool) -> None:
        dialog = page.locator('app-search-dialog [role="dialog"]')
        field = dialog.get_by_role("combobox")

        def shoot(name: str) -> None:
            page.wait_for_timeout(400)
            page.screenshot(path=self.shots / f"{label}-{name}.png")

        def open_search() -> None:
            if touch:
                page.locator(".sidebar-toggle").first.tap()
                page.locator(".rail-search").tap()
            else:
                page.keyboard.press("Control+k")
            field.wait_for(timeout=15_000)

        def find(words: str) -> None:
            field.fill(words)
            dialog.locator('[data-group="own"] a').first.wait_for(timeout=20_000)

        def arrives(thread: str, name: str) -> None:
            page.wait_for_url(f"**/sessions/{thread}*", timeout=20_000)
            place = None
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline and place is None:
                page.wait_for_timeout(500)
                place = page.evaluate(WORD_ON_SCREEN, self.first)
            page.wait_for_timeout(2_500)
            still = page.evaluate(WORD_ON_SCREEN, self.first)
            self.check(
                f"browser {label}: {name} opens at the words, and stays there",
                place is not None and still is not None,
                (place, still),
            )

        # Twice: a fresh browser learns the view mode only after its first requests.
        self.load(page, "/", "app-sidebar")
        page.wait_for_timeout(1_500)
        self.load(page, "/", '[data-testid="chat-composer"]')

        open_search()
        self.check(
            f"browser {label}: the field has the focus",
            field.evaluate("el => el === document.activeElement"),
        )
        shoot("1-start")
        find(f"{self.second} {self.first}")
        if mode == "all":
            dialog.locator('[data-group="others"] a').first.wait_for(timeout=20_000)
        page.wait_for_timeout(800)
        own = dialog.locator('[data-group="own"] a').count()
        others = dialog.locator('[data-group="others"] a').count()
        self.check(
            f"browser {label}: 2 of the admin's own, {'3' if mode == 'all' else 'none'} of others",
            (own, others) == (2, 3 if mode == "all" else 0),
            (own, others),
        )
        shoot("2-found")

        row = dialog.locator(f'a[href^="/sessions/{self.long}?"]')
        if touch:
            row.tap()
        else:
            page.keyboard.press("ArrowDown")
            page.keyboard.press("Enter")
        arrives(self.long, "turn 5 of 70")
        shoot("3-long")
        self.check(
            f"browser {label}: the address holds neither the words nor the message",
            page.url == f"{BASE_URL}/sessions/{self.long}",
            page.url,
        )
        if mode == "all":
            open_search()
            find(f"{self.second} {self.first}")
            theirs = dialog.locator(f'a[href^="/sessions/{self.theirs}?"]')
            theirs.wait_for(timeout=20_000)
            theirs.scroll_into_view_if_needed()
            theirs.tap() if touch else theirs.click()
            arrives(self.theirs, "another person's session")
            shoot("4-theirs")
        if touch:
            return
        for path in ("/inbox", "/settings/general", "/sessions"):
            self.load(page, path, "app-sidebar")
            page.wait_for_timeout(1_000)
            page.keyboard.press("Control+k")
            page.wait_for_timeout(300)
            self.check(
                f"browser {label}: Ctrl K opens it on {path}", field.count() == 1
            )
            page.keyboard.press("Escape")
            page.wait_for_timeout(300)
            self.check(f"browser {label}: Esc closes it on {path}", field.count() == 0)

    # -- the end ----------------------------------------------------------
    def cleanup(self) -> None:
        def quietly(what: str, step: Any) -> None:
            try:
                step()
            except Exception as error:  # noqa: BLE001 - go on with the rest
                self.check(f"cleanup: {what}", False, str(error)[:300])

        ids = ",".join(map(sql_literal, self.threads))
        people = ",".join(sql_literal(p["id"]) for p in self.people.values())
        if self.view_mode:
            quietly("the admin's view", lambda: self.set_view(self.view_mode))
        if ids:
            quietly(
                "sessions",
                # With the triggers off: the delete guard asks for a retirement
                # that rows made by SQL never had. So nothing cascades either.
                lambda: self.psql(
                    "BEGIN;\nSET LOCAL session_replication_role = replica;\n"
                    f"DELETE FROM thread_messages WHERE thread_id IN ({ids});\n"
                    f"DELETE FROM threads WHERE id IN ({ids});\nCOMMIT;"
                ),
            )
        if people:
            quietly(
                "tokens",
                lambda: self.psql(
                    f"DELETE FROM auth_tokens WHERE user_id IN ({people});"
                ),
            )
            quietly(
                "users",
                lambda: self.psql(
                    f"UPDATE users SET is_approved = false WHERE id IN ({people});"
                ),
            )

    def run(self) -> int:
        self.shots.mkdir(parents=True, exist_ok=True)
        print(f"gate {self.gate_id}; screenshots in {self.shots}")
        self.admin = self.admin_token()
        try:
            self.setup()
            self.api()
            if not self.args.skip_browser:
                self.admin = self.admin_token()
                self.browser()
        finally:
            if not self.args.keep:
                self.admin = self.admin_token()
                self.cleanup()
        failed = [name for name, ok in self.results if not ok]
        print(f"{len(self.results) - len(failed)} passed, {len(failed)} failed")
        return 1 if failed else 0


def main(argv: list[str] | None = None) -> int:
    args = parser().parse_args(argv)
    problem = refusal(args)
    if problem:
        print(f"refused: {problem}", file=sys.stderr)
        return 2
    if not args.run:
        print(__doc__)
        return 0
    return Gate(args).run()


if __name__ == "__main__":
    raise SystemExit(main())
