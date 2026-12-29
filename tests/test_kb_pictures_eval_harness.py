"""Offline checks for the picture corpus and the two search arms."""

from __future__ import annotations

import json
import shutil
from collections import Counter
from pathlib import Path

import httpx
import pytest
import yaml
from PIL import Image

from eval.kb_pictures import corpus, run

ROOT = Path(__file__).resolve().parents[1] / "eval/kb_pictures"


def manifest():
    return yaml.safe_load((ROOT / "pictures.yaml").read_text(encoding="utf-8"))


def test_validate_only_and_published_credits(capsys):
    assert run.main(["--validate-only"]) == 0
    assert "60 pictures, 15 notes and 120 questions" in capsys.readouterr().out
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    assert readme.split("## Sources and licences\n", 1)[1].strip() == corpus.sources(
        manifest()
    )


@pytest.mark.parametrize(
    ("field", "value", "message"),
    [
        ("file", "IMG_3102.jpg", "distinct"),
        ("path", "knowledge/oops.jpg", "path"),
        ("licence", "CC-BY-4.0", "licence"),
        ("author", "", "author"),
        ("source", None, "source"),
        ("group", "singleton", "at least three"),
    ],
)
def test_bad_picture_record(field, value, message):
    pictures = manifest()
    pictures[0][field] = value
    with pytest.raises(ValueError, match=message):
        corpus.check_pictures(pictures, ROOT / "pictures")


@pytest.mark.parametrize("problem", ["metadata", "1024", "4 MB"])
def test_bad_image(tmp_path, problem):
    pictures = manifest()
    folder = shutil.copytree(ROOT / "pictures", tmp_path / "pictures")
    path = folder / "fruit-and-water.jpg"
    if problem == "metadata":
        exif = Image.Exif()
        exif[271] = "Example camera"
        Image.new("RGB", (10, 10)).save(path, exif=exif)
    elif problem == "1024":
        Image.new("RGB", (5, 1025)).save(path)
    else:
        with path.open("ab") as f:
            f.truncate(4_000_001)
    with pytest.raises(ValueError, match=problem):
        corpus.check_pictures(pictures, folder)


@pytest.mark.parametrize(
    ("change", "message"),
    [
        (lambda qs: qs[0].update(answers=["gone.jpg"]), "unknown"),
        (lambda qs: qs[0].update(answers=[]), "wrong answers"),
        (lambda qs: qs[-1].update(answers=["IMG_3102.jpg"]), "wrong answers"),
        (lambda qs: qs[0].update(language="en"), "balanced"),
        (lambda qs: qs[0].update(form="sentence"), "balanced"),
        (lambda qs: qs.pop(), "balanced"),
        (lambda qs: qs.append(qs[0]), "repeated"),
    ],
)
def test_bad_answer_key(change, message):
    pictures, notes, questions = corpus.load()
    change(questions)
    with pytest.raises(ValueError, match=message):
        corpus.check_questions(questions, pictures, corpus.check_notes(notes, pictures))


def test_embed_has_to_resolve(tmp_path):
    pictures, notes, _ = corpus.load()
    bad = tmp_path / notes[0].name
    bad.write_text(notes[0].read_text().replace("../pics/", "../pics/typo-"))
    with pytest.raises(ValueError, match="missing picture"):
        corpus.check_notes([bad, *notes[1:]], pictures)


KB = "00000000-0000-4000-8000-000000000001"
ARGS = [
    "--server",
    "https://example.invalid",
    "--token-env",
    "TEST_TOKEN",
    "--kb",
    KB,
    "--clean",
]


class Server:
    def __init__(self):
        pictures, notes, questions = corpus.load()
        self.uploads = {
            p["path"]: (ROOT / "pictures" / p["file"]).read_bytes() for p in pictures
        }
        self.uploads.update(
            {f"knowledge/notes/{n.name}": n.read_bytes() for n in notes}
        )
        self.questions = {q["query"]: q for q in questions}
        self.stored = {}
        self.probes = []
        self.calls = Counter()
        self.ranks = {}
        self.words = False
        self.legacy = False
        self.conflict = None

    def __call__(self, request):
        assert request.headers["authorization"] == "Bearer test-only"
        assert request.headers["user-agent"] == "srw-eval/1.0"
        prefix = f"/api/knowledge/bases/{KB}/files/"
        if request.method in ("PUT", "DELETE"):
            assert request.url.path.startswith(prefix)
            path = request.url.path.removeprefix(prefix)
            if request.method == "PUT":
                assert request.headers["if-none-match"] == "*"
                assert request.content == self.uploads[path]
                if path == self.conflict:
                    return httpx.Response(412)
                self.stored[path] = f"{len(self.stored) + 1:040x}"
                return httpx.Response(
                    200, json={"path": path, "version": self.stored[path]}
                )
            assert request.headers["if-match"] == f'"{self.stored.pop(path)}"'
            return httpx.Response(200, json={"deleted": True})

        assert request.method == "POST" and request.url.path == "/api/knowledge/search"
        body = json.loads(request.content)
        assert body["bases"] == [KB]
        if self.words:
            assert body["mode"] == "words"
        else:
            assert "mode" not in body
        if self.legacy:
            assert not self.stored and "kind" not in body
            return httpx.Response(200, json={"hits": []})
        if body["query"] not in self.questions:
            assert "kind" not in body
            pending = 2 if self.stored and 2 not in self.probes else 0
            self.probes.append(pending)
            return httpx.Response(
                200, json={"hits": [], "files": [], "pending_files": pending}
            )
        assert self.stored.keys() == self.uploads.keys()
        assert self.probes[-2:] == [2, 0]
        q = self.questions[body["query"]]
        key = q["id"]
        kind = body.get("kind")
        assert kind in (None, ["note"], ["file"])
        self.calls[key, kind[0] if kind else "both"] += 1
        hits = [
            {"note": {"id": "a"}, "score": 0.5},
            {"note": {"id": "b"}, "score": 0.4},
        ]
        matches = []
        if kind == ["file"]:
            hits = []
            assert body["limit"] == 10
            # A matching basename in another directory is a miss.
            matches = [f"knowledge/other/{n}.jpg" for n in range(10)]
            if q["answers"]:
                name = q["answers"][-1]
                matches[0] = f"knowledge/other/{name}"
                rank = self.ranks.get(key, 1)
                if rank:
                    matches[rank - 1] = f"knowledge/pics/{name}"
        elif not kind:
            if key == "short-de-01":
                hits.reverse()
                matches = [
                    "knowledge/pics/berry-bowl.jpg",
                    "knowledge/pics/IMG_3104.jpg",
                ]
            if q["form"] == "missing":
                matches = [
                    "knowledge/pics/IMG_3102.jpg",
                    "knowledge/pics/melon-salad.jpg",
                ]
            elif key == "note-en-01":
                matches = ["knowledge/pics/IMG_3102.jpg", "knowledge/other/index.pdf"]
        return httpx.Response(
            200,
            json={
                "hits": hits,
                "files": [{"path": p} for p in matches],
                "pending_files": 0,
                "mode": body.get("mode", "hybrid"),
            },
        )


@pytest.fixture
def server(tmp_path, monkeypatch):
    fake = Server()
    transport = httpx.MockTransport(fake)
    client = httpx.Client
    monkeypatch.setattr(
        run.httpx, "Client", lambda **kw: client(transport=transport, **kw)
    )
    monkeypatch.setattr(run, "RUNS", tmp_path)
    monkeypatch.setattr(run.time, "sleep", lambda delay: None)
    monkeypatch.setenv("TEST_TOKEN", "test-only")
    return fake


def test_counts_full_paths_and_both_limits(server, tmp_path, capsys):
    server.words = True
    server.ranks = {
        "short-de-01": 2,
        "short-de-02": 5,
        "short-de-03": 6,
        "short-de-04": None,
    }
    assert run.main([*ARGS, "--arm", "names"]) == 0
    assert server.probes == [0, 2, 0]
    assert not server.stored
    assert len(server.calls) == 360 and set(server.calls.values()) == {1}
    out = capsys.readouterr().out
    compact = " ".join(out.split())
    assert "overall 90 95.6% 97.8% 0.965" in compact
    assert "language de 45 91.1% 95.6%" in compact
    assert "kind photo 34 88.2% 94.1%" in compact
    assert "form short 30 86.7% 93.3%" in compact
    assert "overall 90 1.1% 1.1% 0.011" in compact
    assert "Ordinary search (note): 1 picture, 0.07 per question, 1/15" in out
    assert "Ordinary search (missing): 30 pictures, 2.00 per question, 15/15" in out
    assert "Identical note hits: 119/120" in out
    assert "Different hits: short-de-01" in out
    assert "ALARM" not in out
    raw = next(tmp_path.glob("*.json")).read_text()
    assert "test-only" not in raw
    report = json.loads(raw)
    assert report["arm"] == "names" and len(report["results"]) == 120
    rows = {r["id"]: r for r in report["results"]}
    first = rows["short-de-01"]
    assert first["file"]["places"] == {
        "IMG_3104.jpg": None,
        "fresh-raspberries.jpg": None,
        "berry-bowl.jpg": 2,
    }
    assert first["file"]["rank"] == 2 and first["ordinary"]["rank"] == 1
    assert first["ordinary"]["places"]["IMG_3104.jpg"] == 2
    assert rows["short-de-04"]["file"]["rank"] is None
    assert (
        rows["missing-en-01"]["ordinary"]["paths"][1]
        == "knowledge/pics/melon-salad.jpg"
    )


def test_regressions_are_individual_even_when_the_total_improves(
    server, tmp_path, capsys
):
    server.ranks = {f"short-en-{i:02}": None for i in range(1, 6)}
    server.ranks.update({f"short-en-{i:02}": 2 for i in range(6, 9)})
    assert run.main(ARGS) == 0
    assert "ALARM" in capsys.readouterr().out
    baseline = next(tmp_path.glob("*.json"))
    old = json.loads(baseline.read_text())
    old["results"].reverse()
    baseline.write_text(json.dumps(old))
    for losses, exit_code in [(5, 0), (6, 1)]:
        server.ranks = {f"short-de-{i:02}": 2 for i in range(1, losses + 1)}
        server.ranks.update({f"short-de-{i:02}": None for i in range(1, 5)})
        server.probes.clear()
        assert run.main([*ARGS, "--compare", str(baseline)]) == exit_code
        out = capsys.readouterr().out
        assert f"First places lost: {losses}" in out and "ALARM" not in out
        assert not server.stored
    assert len(list(tmp_path.glob("*.json"))) == 3


def test_names_can_miss_without_a_model_alarm_and_leave_the_inputs(server, capsys):
    server.words = True
    server.ranks = {q["id"]: None for q in server.questions.values()}
    assert run.main([arg for arg in ARGS if arg != "--clean"] + ["--arm", "names"]) == 0
    assert "ALARM" not in capsys.readouterr().out
    assert server.stored.keys() == server.uploads.keys()


def test_no_files_stops_before_upload(server, capsys):
    server.legacy = True
    assert run.main(ARGS) == 2
    assert "no 'files'" in capsys.readouterr().err
    assert not server.stored and not server.calls


def test_different_answer_key_stops_before_upload(server, tmp_path, capsys):
    baseline = tmp_path / "old.json"
    rows = list(server.questions.values())
    rows[0]["answers"] = ["IMG_3102.jpg"]
    baseline.write_text(json.dumps({"results": rows}))
    assert run.main([*ARGS, "--compare", str(baseline)]) == 2
    assert "answer key for short-de-01" in capsys.readouterr().err
    assert not server.probes


def test_existing_path_stops_and_cleans_only_successful_creates(server, capsys):
    server.conflict = "knowledge/notes/pic-power.md"
    assert run.main(ARGS) == 2
    assert "412" in capsys.readouterr().err
    assert not server.stored and not server.calls
