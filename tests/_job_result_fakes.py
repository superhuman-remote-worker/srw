"""A forge in memory and one finished UI job, for the job result tests.

The job is the scene of ``cockpit/src/app/core/models/fixtures/job-result.json``
and ``job-result-problem.json``: a pricing page redesign with three
deliverables, six screenshots (one the agent forgot to list), a test report,
its own checks, two critic rounds and citations. Its evidence manifest is built
by the production code from the same files.
"""

from __future__ import annotations

import hashlib
import struct
import zlib
from itertools import count
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch

from orchestrator.services import job_evidence

JOB_ID = "7c1f3a52-6d0e-4b8a-9f43-2a5e8c1d7b60"
HEAD = "4be1d0a7c93f52e8816a0b7d3f9c24e5a6b8d0f1"
RECORDED_AT = "2026-12-22T14:10:07+00:00"
REPO = "job-7c1f3a52"


def png(width: int, height: int, fill: bytes = b"\0") -> bytes:
    """A plain one-bit PNG whose size depends on no compressor's version."""
    row = b"\0" + fill * ((width + 7) // 8)
    raw = row * height
    blocks = [raw[i : i + 65535] for i in range(0, len(raw), 65535)]
    body = b"".join(
        struct.pack("<BHH", i == len(blocks) - 1, len(b), 0xFFFF ^ len(b)) + b
        for i, b in enumerate(blocks)
    )

    def chunk(kind: bytes, data: bytes) -> bytes:
        crc = zlib.crc32(kind + data)
        return struct.pack(">I", len(data)) + kind + data + struct.pack(">I", crc)

    return (
        b"\x89PNG\r\n\x1a\n"
        + chunk(b"IHDR", struct.pack(">IIBBBBB", width, height, 1, 0, 0, 0, 0))
        + chunk(b"IDAT", b"\x78\x01" + body + struct.pack(">I", zlib.adler32(raw)))
        + chunk(b"IEND", b"")
    )


class FakeForge:
    """One repository's files at one commit, and a record of what was asked."""

    def __init__(
        self,
        files: dict[str, bytes],
        *,
        head: str | None = HEAD,
        initialized: bool = True,
        parent_files: dict[str, bytes] | None = None,
    ) -> None:
        self.files = files
        self.head = head
        self.is_initialized = initialized
        self.parent_files = parent_files or {}
        self.reads: list[str] = []
        self.listings: list[str] = []
        self.listing_fails = False
        self.json_files: dict[str, dict[str, Any]] = {}
        #: Paths that are symbolic links; their "content" is the target.
        self.links: set[str] = set()

    async def get_branch_head_sha(self, repo, branch, *, redact_coordinates=False):
        return self.head

    async def list_tree(self, repo, ref):
        self.listings.append(ref)
        if self.listing_fails:
            return None
        files = self.files if ref == self.head else self.parent_files
        folders = {
            path.rsplit("/", depth)[0]
            for path in files
            for depth in range(1, path.count("/") + 1)
        }
        return [
            {"path": path, "type": "tree", "mode": "040000", "sha": "0" * 40}
            for path in sorted(folders)
        ] + [
            {
                "path": path,
                "type": "blob",
                "mode": "120000" if path in self.links else "100644",
                "size": len(data),
                "sha": hashlib.sha1(data).hexdigest(),
            }
            for path, data in files.items()
        ]

    async def get_file_bytes(self, repo, path, ref=None, *, redact_coordinates=False):
        self.reads.append(path)
        return self.files.get(path) if ref == self.head else None

    async def get_file(self, repo, path, ref=None):
        return self.json_files.get(path)


STORE = SimpleNamespace()

PRICING_HTML = b"<!doctype html>\n<title>Pricing</title>\n" + b"<p>Plan</p>\n" * 400
STYLES = b".plan { border-radius: 12px; }\n" * 60
HANDOFF = b"# Pricing page\n\nWhat changed and why.\n" * 24

FILES: dict[str, bytes] = {
    "output/pricing/pricing.html": PRICING_HTML,
    "output/pricing/pricing.css": STYLES,
    "output/handoff.md": HANDOFF,
    "evidence/light-1440.png": png(1440, 900),
    "evidence/dark-1440.png": png(1440, 900),
    "evidence/tablet-768.png": png(768, 1024),
    "evidence/phone-375.png": png(375, 812),
    "evidence/phone-menu-375.png": png(375, 812),
    "evidence/yearly-toggle.png": png(1440, 900, b"\xff"),
    "evidence/playwright.txt": b"Running 14 tests using 2 workers\n14 passed (9.8s)\n",
    "todos.yaml": b"todos: []\n",
}


def shot(label: str, name: str) -> dict[str, str]:
    return {
        "kind": "screenshot",
        "label": label,
        "media_type": "image/png",
        "source": f"evidence/{name}.png",
    }


def completion() -> dict[str, Any]:
    """What the agent handed in with ``job_complete``."""
    return {
        "status": "pending_review",
        "freeze_type": "job_complete",
        "timestamp": "2026-12-22T14:09:58.120000",
        "head_commit": HEAD,
        "summary": (
            "The pricing page now shows three plans side by side with a monthly and "
            "yearly switch, works in light and dark mode, and folds into one column "
            "on phones. Prices come from the same table as the checkout."
        ),
        "notes": "The Enterprise button still points at the old contact form.",
        "deliverables": [
            "output/pricing/pricing.html",
            "output/pricing/pricing.css",
            "output/handoff.md",
        ],
        "confidence": 0.95,
        "citations": {"total": 12, "verified": 12, "unverified_count": 0},
        "evidence": [
            shot("Light mode, 1440 wide", "light-1440"),
            shot("Dark mode, 1440 wide", "dark-1440"),
            shot("Tablet, 768 wide", "tablet-768"),
            # No kind and no type: the server reads both from the file.
            {"label": "Phone, 375 wide", "source": "evidence/phone-375.png"},
            shot("Phone menu open", "phone-menu-375"),
            {
                "kind": "test_report",
                "label": "Playwright run",
                "media_type": "text/plain",
                "source": "evidence/playwright.txt",
            },
        ],
        "checks": [
            {
                "title": "Page renders at 375, 768 and 1440 without sideways scrolling",
                "status": "passed",
                "evidence": [
                    "evidence/phone-375.png",
                    "evidence/tablet-768.png",
                    "evidence/light-1440.png",
                ],
            },
            {
                "title": "Dark mode keeps readable contrast",
                "status": "passed",
                "detail": "Lowest ratio found: 5.3 to 1, on the plan captions.",
                "evidence": ["evidence/dark-1440.png"],
            },
            {
                "title": "Existing browser tests",
                "status": "passed",
                "detail": "14 of 14",
                "evidence": ["evidence/playwright.txt"],
            },
            {
                "title": "Safari on a real iPhone",
                "status": "not_checked",
                "detail": "No device in this workspace.",
                "evidence": [],
            },
        ],
    }


F1 = {
    "id": "F1",
    "severity": "high",
    "claim": "The yearly switch changes the label but not the price that is shown.",
}
F2 = {
    "id": "F2",
    "severity": "low",
    "claim": "The plan names use two different capitalisations.",
}


def critic_round(number: int, verdict: str, **fields: Any) -> dict[str, Any]:
    return {
        "round": number,
        "critic_job_id": f"critic-{number}",
        "verdict": verdict,
        "opened": [],
        "dispositions": [],
        **fields,
    }


APPROVED_ROUNDS = [
    critic_round(1, "returned", opened=[F1]),
    critic_round(
        2,
        "approved",
        dispositions=[{"id": "F1", "disposition": "RESOLVED", "quote": "yearly"}],
    ),
]


def job_row(payload: dict[str, Any], **overrides: Any) -> dict[str, Any]:
    return {
        "id": JOB_ID,
        "status": "pending_review",
        "repo_name": REPO,
        "branch_name": None,
        "parent_job_id": None,
        "config_override": None,
        "context": {},
        "freeze_data": payload,
        "completed_at": None,
        **overrides,
    }


async def completed_job(
    payload: dict[str, Any],
    forge: FakeForge,
    *,
    context: dict[str, Any] | None = None,
    store: Any = STORE,
    **overrides: Any,
) -> dict[str, Any]:
    """The job row after ``/complete`` recorded its evidence manifest."""
    job = job_row(payload, context=dict(context or {}), **overrides)
    ids = count(1)
    with (
        patch.object(
            job_evidence, "_opaque_id", lambda: f"ev_{next(ids):02d}a7c4e19b30"
        ),
        patch.object(job_evidence, "_now_iso", lambda: RECORDED_AT),
    ):
        manifest = await job_evidence.build_evidence_manifest(
            job, {"freeze_data": payload}, db=store, gitea=forge
        )
    job["context"]["evidence_manifest"] = manifest
    return job


def approved(job: dict[str, Any]) -> dict[str, Any]:
    """The same row after somebody approved it: the payload column is cleared."""
    return {**job, "status": "completed", "freeze_data": None}


def problem_scene() -> tuple[dict[str, Any], dict[str, bytes], dict[str, Any]]:
    """The second fixture: a file that is not there, a failed check, a
    screenshot that never arrived, an unsure agent and a returning critic."""
    payload = completion()
    payload["confidence"] = 0.4
    payload["notes"] = "I could not get the yearly switch to update the prices."
    payload["citations"] = {"total": 12, "verified": 11, "unverified_count": 1}
    payload["checks"][2] = {
        "title": "Existing browser tests",
        "status": "failed",
        "detail": "12 of 14. Both yearly price tests fail.",
        "evidence": ["evidence/playwright.txt"],
    }
    files = dict(FILES)
    del files["output/handoff.md"]
    del files["evidence/phone-menu-375.png"]
    files["evidence/playwright.txt"] = (
        b"Running 14 tests using 2 workers\n2 failed, 12 passed (11.2s)\n"
    )
    context = {
        "required_deliverables": ["output/handoff.md"],
        "verification_rounds": [critic_round(1, "returned", opened=[F1, F2])],
    }
    return payload, files, context
