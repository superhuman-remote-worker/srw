"""Talks at once per model server; browser_live_talk.md §4.2.

A model server keeps up with so many talks; one more and all of them hear
gaps. A stage says how many its server takes (``max_talks``, empty: no
limit), and a talk needs a free place at every server of its voice. Profiles
that name the same server share its places. ``max_sessions`` limits the whole
gateway beside that.

A place is counted and never booked: a session has its places until it is
closed, so whatever ends a talk gives them back.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable, Mapping
from typing import TYPE_CHECKING
from urllib.parse import urlsplit

from voice_gateway.session import ProtocolError

if TYPE_CHECKING:
    from voice_gateway.session import Session

logger = logging.getLogger(__name__)

#: Every session has a place at the gateway itself.
GATEWAY = "the gateway"


def server(base_url: str) -> str:
    """One name for a server, however its address is written."""
    url = urlsplit(base_url)
    port = url.port or {"http": 80, "https": 443}.get(url.scheme)
    return f"{url.scheme}://{url.hostname}:{port}{url.path.rstrip('/')}"


class Places:
    def __init__(
        self,
        engines: Mapping[str, object],
        sessions: Mapping[str, Session],
        max_sessions: int | None = None,
    ):
        """``engines`` are the profiles' factories; one that uses model
        servers has ``servers``: pairs of an address and its ``max_talks``."""
        self.sessions = sessions
        self.limits: dict[str, int] = {}
        if max_sessions is not None:
            self.limits[GATEWAY] = max_sessions
        self.needs: dict[str, frozenset[str]] = {}
        for name, engine in engines.items():
            needs = {GATEWAY}
            for base_url, limit in getattr(engine, "servers", ()):
                needs.add(server(base_url))
                if limit is not None:
                    # Two profiles that disagree: the smaller number holds.
                    known = self.limits.get(server(base_url), limit)
                    self.limits[server(base_url)] = min(known, limit)
            self.needs[name] = frozenset(needs)

    def take(self, session: Session, model: str | None) -> None:
        """Give ``session`` a place at every server of the profile ``model``,
        or refuse it. Before the accept the profile may be unknown: then one
        that has room must exist, and the accept decides."""
        if model is None and len(self.needs) == 1:
            (model,) = self.needs
        if model is not None:
            needs = self.needs[model]
            full = self._full(session, needs)
        else:
            needs = frozenset({GATEWAY})
            full_at = [self._full(session, each) for each in self.needs.values()]
            full = min(full_at, key=len) if full_at and all(full_at) else []
        if full:
            logger.info(
                "call %s refused as busy: %s",
                session.id,
                ", ".join(f"{self.limits[at]} talks at {at}" for at in full),
            )
            raise ProtocolError(
                409, "busy", "Every place for a talk is taken. Please try again later."
            )
        session.places = needs

    def _full(self, session: Session, needs: Iterable[str]) -> list[str]:
        others = [
            s
            for s in self.sessions.values()
            if s is not session and s.state != "closed"
        ]
        return sorted(
            at
            for at in needs
            if at in self.limits
            and sum(at in other.places for other in others) >= self.limits[at]
        )
