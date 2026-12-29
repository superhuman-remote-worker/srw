"""The one refusal of work whose expert is not there: a name nobody has, or an
expert that was retired. A route answers with it as with any other refusal; what
asks about a job that does not exist yet (the voice of a live automation) can tell
it from the rest."""

from __future__ import annotations

from fastapi import HTTPException


class ExpertUnavailable(HTTPException):
    def __str__(self) -> str:
        return str(self.detail)


def unknown_expert(name: str) -> ExpertUnavailable:
    return ExpertUnavailable(
        400,
        f"Unknown expert {name!r}. GET /api/experts lists the ones there are; a saved "
        "expert is named by its id in expert_id.",
    )


__all__ = ["ExpertUnavailable", "unknown_expert"]
