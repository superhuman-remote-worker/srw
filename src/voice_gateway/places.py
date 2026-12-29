"""Talks at once per model server; browser_live_talk.md §4.2.

A model server keeps up with so many talks; one more and all of them hear
gaps. A stage says how many its server takes (``max_talks``, empty: no
limit), and a talk needs a free place at every server of its voice. Profiles
that name the same server share its places. ``max_sessions`` limits the whole
gateway beside that. A voice that came with its talk (§4.11) brings its own
servers and numbers, which hold while the talk is open.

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


#: The servers a voice needs, each with the talks it takes (None: no limit).
Needs = dict[str, int | None]


def _needs(servers: Iterable[tuple[str, int | None]]) -> Needs:
    needs: Needs = {GATEWAY: None}
    for base_url, limit in servers:
        at = server(base_url)
        needs[at] = _smaller(needs.get(at), limit)
    return needs


def _smaller(*limits: int | None) -> int | None:
    """Two voices that disagree about a server: the smaller number holds."""
    return min((limit for limit in limits if limit is not None), default=None)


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
        self.needs: dict[str, Needs] = {
            name: _needs(getattr(engine, "servers", ()))
            for name, engine in engines.items()
        }
        #: What the operator set, whatever talks are open.
        self.limits: Needs = {GATEWAY: max_sessions}
        for needs in self.needs.values():
            for at, limit in needs.items():
                self.limits[at] = _smaller(self.limits.get(at), limit)

    def take(
        self,
        session: Session,
        model: str | None,
        servers: Iterable[tuple[str, int | None]] | None = None,
        backup: Iterable[tuple[str, int | None]] = (),
    ) -> None:
        """Give ``session`` a place at every server of the profile ``model``,
        or refuse it. Before the accept the profile may be unknown: then one
        that has room must exist, and the accept decides. ``servers`` are those
        of the talk's own voice and stand for a profile's; none yet: only a
        place at the gateway. The servers of its ``backup`` voice count from
        now on too, or the talk might find them full when it needs them."""
        param = None
        if servers is None and model is None and len(self.needs) == 1:
            (model,) = self.needs
        if servers is not None or model is not None:
            needs = self.needs[model] if servers is None else _needs(servers)
            full = self._full(session, needs)
            if backup and not full:
                needs = _needs([*(servers or ()), *backup])
                full, param = self._full(session, needs), "backup"
        else:
            needs = _needs(())
            full_at = [self._full(session, each) for each in self.needs.values()]
            full = min(full_at, key=len) if full_at and all(full_at) else {}
        if full:
            logger.info(
                "call %s refused as busy: %s",
                session.id,
                ", ".join(f"{limit} talks at {at}" for at, limit in full.items()),
            )
            raise ProtocolError(
                409,
                "busy",
                "Every place for a talk is taken. Please try again later.",
                param,
            )
        session.places = needs

    def _full(self, session: Session, needs: Needs) -> dict[str, int]:
        """The servers without a free place, with the number that holds."""
        others = [
            s
            for s in self.sessions.values()
            if s is not session and s.state != "closed"
        ]
        full = {}
        for at, own in sorted(needs.items()):
            taken = [other.places[at] for other in others if at in other.places]
            limit = _smaller(self.limits.get(at), own, *taken)
            if limit is not None and len(taken) >= limit:
                full[at] = limit
        return full
