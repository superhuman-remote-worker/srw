"""Past-session search without a database (WP5, personal_memory.md §4.5).

* The pattern rules ported from ALC ``past_chats_test``: the dialect models
  write, literal text, the 256-character cap, dates in UTC, and the three
  fixes: back-references refused, "too complex" told apart from a syntax
  error, the timeout mapped.
* The agent routes: refused with the A.3 text when the stored grant lacks
  past sessions, the installation's switch is off or the user paused; served
  in a project whose memory switch is off; the scope is the credential's user
  and project, whatever the body says.
"""

from __future__ import annotations

from datetime import datetime, timezone

import asyncpg
import pytest

import shared.personal_memory as lines
from orchestrator.services import past_sessions as ps
from tests.test_personal_memory_grant import (  # noqa: F401 - the fixture
    THREAD,
    GrantStore,
    _client,
    _grant,
    world,
)
from tests.test_personal_memory_service import PROJECT, USER


class TestPatterns:
    def test_word_boundaries_and_inline_flags_become_postgres(self):
        assert ps.postgres_regex(r"\bcat\b") == r"\ycat\y"
        assert ps.postgres_regex(r"\Bat") == r"\Yat"
        assert ps.postgres_regex(r"[\b]x") == r"[\b]x", "inside brackets unchanged"
        assert ps.postgres_regex("(?i)lisbon") == "lisbon"
        assert ps.postgres_regex("[]a]b") == "[]a]b"
        assert ps.postgres_regex("[[:alpha:]]+") == "[[:alpha:]]+"

    def test_a_back_reference_is_refused(self):
        with pytest.raises(ps.PastSessionsRefused, match="Back-references"):
            ps.postgres_regex(r"(\w+) \1")
        assert ps.postgres_regex(r"[\1]") == r"[\1]", (
            "not a back-reference in a bracket"
        )

    def test_literal_text_and_the_per_line_prefix(self):
        assert ps.search_regex("C++ (a.b)", literal=True) == r"(?n)C\+\+ \(a\.b\)"
        assert ps.search_regex(r"\bx", literal=False) == r"(?n)\yx"

    def test_the_cap_and_an_empty_pattern(self):
        assert ps.search_regex("x" * 256, literal=False)
        with pytest.raises(ps.PastSessionsRefused, match="longer than 256"):
            ps.search_regex("x" * 257, literal=False)
        with pytest.raises(ps.PastSessionsRefused, match="Give a pattern"):
            ps.search_regex("   ", literal=False)

    def test_dates_are_utc_unless_they_name_a_zone(self):
        assert ps.moment("2026-11-03", "after") == datetime(
            2026, 11, 3, tzinfo=timezone.utc
        )
        assert ps.moment("2026-11-03T18:00+01:00", "after").utcoffset().seconds == 3600
        assert ps.moment(None, "after") is None and ps.moment(" ", "after") is None
        with pytest.raises(ps.PastSessionsRefused, match="must be a date"):
            ps.moment("last week", "after")
        with pytest.raises(ps.PastSessionsRefused, match="earlier than before"):
            ps.period("2026-11-05", "2026-11-05")


class TestFailures:
    def test_too_complex_is_not_a_syntax_error(self):
        complex_ = asyncpg.exceptions.InvalidRegularExpressionError(
            "invalid regular expression: regular expression is too complex"
        )
        syntax = asyncpg.exceptions.InvalidRegularExpressionError(
            "invalid regular expression: parentheses () not balanced"
        )
        assert "too complex" in str(ps.search_failed(complex_))
        assert "not a valid regular expression" not in str(ps.search_failed(complex_))
        refused = str(ps.search_failed(syntax))
        assert "not a valid regular expression" in refused and "literal" in refused
        assert "parentheses () not balanced" in refused

    def test_the_timeout_and_anything_else(self):
        canceled = asyncpg.exceptions.QueryCanceledError("canceling statement")
        assert str(ps.search_failed(canceled)).startswith("The search took too long.")
        assert ps.search_failed(RuntimeError("other")) is None


class PastStore(GrantStore):
    """The grant store, recording the scope each past-session query got."""

    def __init__(self) -> None:
        super().__init__()
        self.scopes: list = []

    async def search_past_sessions(self, scope, regex, **options):
        self.scopes.append(scope)
        return [], 0, 0, []

    async def list_past_sessions(self, scope, **options):
        self.scopes.append(scope)
        return [], 0

    async def past_session_seqs(self, scope, session_id):
        self.scopes.append(scope)
        return []


@pytest.fixture
def past(world):  # noqa: F811
    store = PastStore()
    store.eligibility = world.store.eligibility
    world.store = store
    world.deps = type(world.deps)(
        store=store,
        forge=world.forge,
        enabled=world.deps.enabled,
        today=world.deps.today,
        sleep=world.deps.sleep,
    )
    return world


ROUTES = (
    ("search", {"pattern": "lisbon", "user_id": "someone-else"}),
    ("list", {"project_id": "another-project"}),
    ("read", {"session": "s-1"}),
)


class TestTheRoutes:
    @pytest.mark.asyncio
    async def test_the_scope_is_the_credentials_user_and_project(self, past):
        await _grant(past)
        client, _deps = _client(past)
        for action, body in ROUTES:
            answer = client.post(
                f"/api/session-runtime/past-sessions/{action}", json=body
            ).json()
            assert answer["text"] != lines.PAST_SESSIONS_NOT_AVAILABLE, action
        assert [(s.user_id, s.project_id) for s in past.store.scopes] == [
            (USER, PROJECT)
        ] * 3

    @pytest.mark.asyncio
    async def test_a_project_switched_off_keeps_them(self, past):
        await _grant(past)
        past.store.switches[PROJECT] = False
        client, _deps = _client(past)
        answer = client.post("/api/session-runtime/past-sessions/list", json={}).json()
        assert answer["text"].startswith("There are no earlier sessions")

    @pytest.mark.asyncio
    @pytest.mark.parametrize("why", ["no grant", "installation off", "paused"])
    async def test_refused_with_the_text_and_nothing_is_queried(self, past, why):
        await _grant(past)
        if why == "no grant":
            past.store.grants[THREAD] = (True, False)
        elif why == "installation off":
            past.state.enabled = False
        else:
            await past.store.set_user_memory_paused(USER, True)
        client, _deps = _client(past)
        for action, body in ROUTES:
            answer = client.post(
                f"/api/session-runtime/past-sessions/{action}", json=body
            ).json()
            assert answer == {"text": lines.PAST_SESSIONS_NOT_AVAILABLE}, action
        assert past.store.scopes == []
