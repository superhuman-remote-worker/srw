"""Evidence beyond the declared list (job_result_page §2.5-2.7).

What the platform picks up from ``evidence/``, what a check names, and what
stays readable after approval, each with the forgeries it must not open: an
opaque ID may reach a file the completion named or one under ``evidence/``,
at the pinned revision, and nothing else.
"""

from __future__ import annotations

import io
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from PIL import Image

from orchestrator.services import job_evidence
from orchestrator.services.job_evidence import (
    declared_checks,
    load_evidence_bytes,
    read_evidence_entry,
    sanitize_file_text,
)
from shared.content_redaction import sanitize
from tests._job_result_fakes import (
    STORE,
    FakeForge,
    approved,
    completed_job,
    png,
)

CLAIM = {
    "freeze_type": "job_complete",
    "summary": "done",
    "deliverables": ["output/report.md"],
    "head_commit": "f" * 40,
}


TOKEN = "ghp_" + "a1B2" * 9
KEY = (
    "-----BEGIN PRIVATE KEY-----\n"
    + "\n".join("QUJD" * 16 for _ in range(20))
    + "\n-----END PRIVATE KEY-----\n"
)


def worker_entries(job):
    return [
        entry
        for entry in job["context"]["evidence_manifest"]["entries"]
        if entry["producer"] == "worker"
    ]


def animated_gif() -> bytes:
    output = io.BytesIO()
    first, second = Image.new("L", (4, 4), 0), Image.new("L", (4, 4), 255)
    first.save(output, format="GIF", save_all=True, append_images=[second])
    return output.getvalue()


class TestCollecting:
    @pytest.mark.asyncio
    async def test_the_evidence_folder_is_picked_up_without_being_listed(self):
        forge = FakeForge(
            {
                "evidence/shot-10.png": png(8, 8),
                "evidence/shot-2.png": png(8, 8),
                "evidence/dark/phone_width.png": png(8, 8),
                "evidence/.gitkeep": b"keep",
                "evidence/.cache/index.bin": b"\0\1",
                "evidence/nothing.txt": b"",
                "output/report.md": b"# Report",
                "src/evidence/other.txt": b"not the folder",
            }
        )
        job = await completed_job(CLAIM, forge)

        assert [
            (entry["label"], entry["kind"], entry["origin"])
            for entry in worker_entries(job)
        ] == [
            ("Phone width", "screenshot", "collected"),
            ("Shot 2", "screenshot", "collected"),
            ("Shot 10", "screenshot", "collected"),
        ]

    @pytest.mark.asyncio
    async def test_a_listed_file_is_not_collected_a_second_time(self):
        forge = FakeForge({"evidence/a.png": png(8, 8), "evidence/b.png": png(9, 9)})
        payload = {**CLAIM, "evidence": [{"label": "A", "source": "./evidence/a.png"}]}

        job = await completed_job(payload, forge)

        assert [(e["label"], e["origin"]) for e in worker_entries(job)] == [
            ("A", "declared"),
            ("B", "collected"),
        ]

    @pytest.mark.asyncio
    async def test_a_copy_of_a_listed_file_is_not_shown_again(self):
        forge = FakeForge(
            {"evidence/phone.png": png(8, 8), "evidence/phone-open.png": png(8, 8)}
        )
        payload = {
            **CLAIM,
            "evidence": [{"label": "Phone", "source": "evidence/phone.png"}],
        }

        job = await completed_job(payload, forge)

        assert [entry["label"] for entry in worker_entries(job)] == ["Phone"]

    @pytest.mark.asyncio
    async def test_a_file_left_from_an_earlier_round_is_not_this_rounds_evidence(self):
        first = FakeForge(
            {"evidence/old.png": png(8, 8), "evidence/new.png": png(9, 9)}
        )
        before = await completed_job(CLAIM, first)
        assert len(worker_entries(before)) == 2
        second = FakeForge(
            {
                "evidence/old.png": png(8, 8),
                "evidence/new.png": png(10, 10),
                "evidence/named.png": png(11, 11),
            }
        )
        second.head = "b" * 40
        named = {
            **CLAIM,
            "evidence": [{"label": "Named", "source": "evidence/named.png"}],
        }

        job = await completed_job(named, second, context=before["context"])
        assert [entry["label"] for entry in worker_entries(job)] == ["Named", "New"]

        # An agent that names nothing leaves the choice to the folder.
        job = await completed_job(CLAIM, second, context=before["context"])
        assert {entry["label"] for entry in worker_entries(job)} == {
            "Named",
            "New",
            "Old",
        }

        # The same completion recorded twice is not a new round.
        job = await completed_job(named, first, context=before["context"])
        assert "Old" in {entry["label"] for entry in worker_entries(job)}

    @pytest.mark.asyncio
    async def test_naming_the_folder_itself_is_the_same_as_leaving_it(self):
        forge = FakeForge({"evidence/a.png": png(8, 8)})
        payload = {**CLAIM, "evidence": [{"label": "All", "source": "evidence/"}]}

        job = await completed_job(payload, forge)

        assert [entry["origin"] for entry in worker_entries(job)] == ["collected"]

    @pytest.mark.asyncio
    async def test_the_item_cap_covers_collected_files_too(self):
        forge = FakeForge({f"evidence/{i}.txt": b"x" for i in range(50)})
        job = await completed_job(CLAIM, forge)

        assert len(worker_entries(job)) == job_evidence.MAX_WORKER_ENTRIES
        assert job["context"]["evidence_manifest"]["omitted_count"] == 10

    @pytest.mark.asyncio
    async def test_a_file_over_the_bound_is_never_downloaded(self, monkeypatch):
        monkeypatch.setattr(job_evidence, "FILE_LIMIT_BYTES", 10)
        forge = FakeForge({"evidence/big.bin": b"\0" * 11})

        (entry,) = worker_entries(await completed_job(CLAIM, forge))

        assert (entry["availability"], entry["byte_size"]) == ("oversize", 11)
        assert forge.reads == []

    @pytest.mark.asyncio
    async def test_a_subjob_does_not_hand_in_its_parents_evidence(self):
        """Its branch starts as a copy of the parent's."""
        parent = {"evidence/parent.png": png(8, 8), "evidence/both.txt": b"old"}
        forge = FakeForge(
            {**parent, "evidence/both.txt": b"new", "evidence/own.png": png(8, 8)},
            parent_files=parent,
        )
        store = SimpleNamespace(
            get_job=AsyncMock(
                return_value={"id": "parent", "repo_name": "root", "branch_name": None}
            )
        )
        job = await completed_job(
            CLAIM,
            forge,
            store=store,
            repo_name=None,
            branch_name="job/child",
            parent_job_id="parent",
        )
        assert [entry["label"] for entry in worker_entries(job)] == ["Both", "Own"]

    @pytest.mark.asyncio
    async def test_a_symbolic_link_is_not_followed(self):
        forge = FakeForge({"evidence/link.txt": b"../../etc/passwd"})
        listing = await forge.list_tree("repo", forge.head)
        for item in listing:
            if item["type"] == "blob":
                item["mode"] = "120000"
        forge.list_tree = AsyncMock(return_value=listing)
        payload = {**CLAIM, "evidence": [{"source": "evidence/link.txt"}]}

        (entry,) = worker_entries(await completed_job(payload, forge))

        assert entry["availability"] == "unresolved"
        assert forge.reads == []


class TestChecks:
    def test_checks_are_bounded_and_read_leniently(self):
        checks = declared_checks(
            {
                "checks": [
                    {"title": "  Two\n lines ", "status": "PASS", "detail": "x" * 5000},
                    {"title": "b", "status": "failure", "evidence": "evidence/b.png"},
                    {"title": "c", "status": "Not checked"},
                    {"title": "d", "status": "looks fine"},
                    {"title": "", "status": "passed"},
                    "not a check",
                    {
                        "title": "e",
                        "status": "passed",
                        "evidence": ["../../etc/passwd", "/etc/passwd", 7, "a.txt"],
                    },
                ]
                + [{"title": f"n{i}", "status": "passed"} for i in range(60)]
            }
        )
        assert len(checks) == job_evidence.MAX_CHECKS
        assert [check["status"] for check in checks[:5]] == [
            "passed",
            "failed",
            "not_checked",
            "not_checked",
            "passed",
        ]
        assert checks[0]["title"] == "Two lines"
        assert len(checks[0]["detail"]) == job_evidence.CHECK_DETAIL_CHARS
        assert checks[1]["evidence"] == ["evidence/b.png"]
        assert checks[4]["evidence"] == ["a.txt"]

    @pytest.mark.parametrize("raw", [None, "passed", {"title": "x"}, 3, [None]])
    def test_a_malformed_list_is_no_checks(self, raw):
        assert declared_checks({"checks": raw}) == []

    @pytest.mark.asyncio
    async def test_a_file_only_a_check_names_becomes_evidence(self):
        forge = FakeForge({"output/run.txt": b"14 passed"})
        payload = {
            **CLAIM,
            "checks": [
                {
                    "title": "Tests",
                    "status": "passed",
                    "evidence": ["output/run.txt", "output/never.txt"],
                }
            ],
        }
        job = await completed_job(payload, forge)
        run, never = worker_entries(job)
        report = json.loads(
            job["context"]["evidence_manifest"]["entries"][0]["inline_content"]
        )

        assert (run["label"], run["availability"]) == ("Run", "available")
        assert never["availability"] == "unresolved"
        assert report["checks"][0]["evidence_ids"] == [run["id"], never["id"]]
        # The recorded report is shown to officers: no paths in it.
        assert "evidence" not in report["checks"][0]
        read = await read_evidence_entry(job, run, db=STORE, gitea=forge)
        assert read["content"] == "14 passed"


async def refused(job, entry, forge) -> None:
    forge.reads.clear()
    loaded = await load_evidence_bytes(job, entry, db=STORE, gitea=forge)
    shown = await read_evidence_entry(job, entry, db=STORE, gitea=forge)
    assert loaded.data is None and loaded.problem == "refused"
    assert "REFUSED" in shown["note"] and "content" not in shown
    assert forge.reads == []


class TestReading:
    @pytest.mark.asyncio
    async def test_a_collected_file_reads_at_the_pinned_revision(self):
        forge = FakeForge({"evidence/run.txt": b"14 passed"})
        job = await completed_job(CLAIM, forge)
        (entry,) = worker_entries(job)

        for row in (job, approved(job)):
            read = await read_evidence_entry(row, entry, db=STORE, gitea=forge)
            assert read["content"] == "14 passed"

        forge.files["evidence/run.txt"] = b"15 passed"
        read = await read_evidence_entry(job, entry, db=STORE, gitea=forge)
        assert "tampered" in read["note"] and "content" not in read

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "path",
        [
            "private/key.txt",
            "evidence/../private/key.txt",
            "evidence/./../private/key.txt",
            "/evidence/key.txt",
            "./evidence/key.txt",
            "repo/repo/evidence/key.txt",
            "evidence",
            "evidencekey.txt",
            "repo/private/key.txt",
            None,
            ["evidence/key.txt"],
        ],
    )
    async def test_a_forged_collected_path_outside_the_folder_is_refused(self, path):
        content = b"private"
        forge = FakeForge({"evidence/key.txt": content, "private/key.txt": content})
        job = await completed_job(CLAIM, forge)
        (entry,) = worker_entries(job)
        entry["source"]["path"] = path
        if path is None:
            loaded = await load_evidence_bytes(job, entry, db=STORE, gitea=forge)
            assert loaded.data is None
            return
        await refused(job, entry, forge)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "change",
        [
            {"revision": "b" * 40},
            {"repo": "foreign-repo"},
            {"ref": "foreign-branch"},
            {"type": "inline"},
        ],
    )
    async def test_a_forged_collected_source_is_refused(self, change):
        forge = FakeForge({"evidence/run.txt": b"14 passed"})
        job = await completed_job(CLAIM, forge)
        (entry,) = worker_entries(job)
        entry["source"].update(change)
        await refused(job, entry, forge)
        await refused(approved(job), entry, forge)

    @pytest.mark.asyncio
    async def test_only_a_collected_entry_may_open_the_folder_undeclared(self):
        forge = FakeForge({"evidence/run.txt": b"14 passed"})
        job = await completed_job(CLAIM, forge)
        (entry,) = worker_entries(job)
        entry["origin"] = "declared"
        await refused(job, entry, forge)

    @pytest.mark.asyncio
    async def test_declared_evidence_stays_readable_once_the_payload_moved(self):
        forge = FakeForge({"output/run.txt": b"14 passed"})
        payload = {**CLAIM, "evidence": [{"source": "output/run.txt"}]}
        job = await completed_job(payload, forge)
        (entry,) = worker_entries(job)
        sent_back = {
            **job,
            "status": "processing",
            "freeze_data": None,
            "context": {**job["context"], "last_freeze_data": payload},
        }
        for row in (job, approved(job), sent_back):
            read = await read_evidence_entry(row, entry, db=STORE, gitea=forge)
            assert read["content"] == "14 passed"

    @pytest.mark.asyncio
    async def test_a_job_that_never_completed_cannot_open_a_planted_manifest(self):
        forge = FakeForge({"output/run.txt": b"14 passed"})
        payload = {**CLAIM, "evidence": [{"source": "output/run.txt"}]}
        job = await completed_job(payload, forge)
        (entry,) = worker_entries(job)
        for status in ("created", "processing", "paused", "failed", "pending_review"):
            await refused({**job, "status": status, "freeze_data": None}, entry, forge)

    @pytest.mark.asyncio
    async def test_the_checkout_prefix_the_builder_adds_can_be_read_back(self):
        """Entries under ``repo/`` used to be recorded and then always refused."""
        forge = FakeForge({"repo/output/run.txt": b"14 passed"})
        payload = {**CLAIM, "evidence": [{"source": "output/run.txt"}]}
        job = await completed_job(payload, forge)
        (entry,) = worker_entries(job)

        assert entry["source"]["path"] == "repo/output/run.txt"
        read = await read_evidence_entry(job, entry, db=STORE, gitea=forge)
        assert read["content"] == "14 passed"

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("name", "content"),
        [
            ("evidence/demo.webm", b"\x1a\x45\xdf\xa3....webm"),
            ("evidence/report.pdf", b"%PDF-1.7\n"),
            ("evidence/trace.zip", b"PK\x03\x04...."),
            ("evidence/demo.gif", animated_gif()),
        ],
        ids=["video", "pdf", "archive", "animation"],
    )
    async def test_other_binaries_give_an_officer_metadata_only(self, name, content):
        forge = FakeForge({name: content})
        job = await completed_job(CLAIM, forge)
        (entry,) = worker_entries(job)
        forge.reads.clear()

        read = await read_evidence_entry(job, entry, db=STORE, gitea=forge)

        assert entry["availability"] == "available"
        assert "metadata only" in read["note"]
        assert "content" not in read and "attachment" not in read
        assert forge.reads == []


class TestSanitizingWholeFiles:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("shift", range(0, 1600, 97))
    async def test_a_key_across_a_cut_is_still_one_redaction(self, shift, monkeypatch):
        """The file goes through in pieces; no piece may start inside a key."""
        monkeypatch.setattr(job_evidence, "_SANITIZE_CHUNK_CHARS", 3000)
        text = "log line\n" * ((1500 + shift) // 9) + KEY + "log line\n" * 900

        clean = await sanitize_file_text(text)

        assert clean == sanitize(text)
        assert "QUJD" not in clean.text and clean.count == 1

    @pytest.mark.asyncio
    async def test_one_long_line_is_cut_between_values(self, monkeypatch):
        monkeypatch.setattr(job_evidence, "_SANITIZE_CHUNK_CHARS", 100)
        text = json.dumps([{"password": "hunter2hunter2"}] * 40, separators=(",", ":"))

        clean = await sanitize_file_text(text)

        assert "hunter2" not in clean.text
        assert clean == sanitize(text)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("filler", "secret"),
        [
            ("word ", TOKEN),
            ("word ", f"password: {TOKEN}"),
            ("word ", f"Authorization: Bearer {TOKEN}"),
            ("word ", "https://bot:hunter2hunter2@git.example/x"),
            ("a=1&", f"token={TOKEN}"),
            ("a;", TOKEN),
            ("word ", "password=" + "a1/" * 1000),
            # A key as one line, its line breaks escaped, as in a JSON file.
            ("word ", KEY.strip().replace("\n", "\\n")),
        ],
    )
    async def test_a_long_line_without_a_comma_is_not_cut_in_a_secret(
        self, filler, secret, monkeypatch
    ):
        chunk = 8192
        monkeypatch.setattr(job_evidence, "_SANITIZE_CHUNK_CHARS", chunk)
        for into in range(1, len(secret) + 2, max(1, len(secret) // 12)):
            before = (filler * chunk)[: chunk - into - 1]
            # The filler may stop in a word: a secret starts after a gap.
            text = f"{before}{filler[-1]}{secret}{filler[-1]}{filler * 4000}"

            clean = await sanitize_file_text(text)

            assert clean == sanitize(text), into

    @pytest.mark.asyncio
    async def test_nothing_is_lost_without_a_place_to_cut(self, monkeypatch):
        monkeypatch.setattr(job_evidence, "_SANITIZE_CHUNK_CHARS", 100)
        assert (await sanitize_file_text("a" * 1050)).text == "a" * 1050
        assert (await sanitize_file_text("")).text == ""
