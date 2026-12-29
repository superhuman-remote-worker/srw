"""Check the frozen pictures, notes and answer key without contacting SRW."""

from __future__ import annotations

import re
from collections import Counter
from pathlib import Path

import yaml
from PIL import Image

from shared.runtime.knowledge.note_header import load_header, split_note
from shared.runtime.knowledge.note_links import Names, body_links

ROOT = Path(__file__).parent
PHONE = re.compile(r"(?:IMG_\d{4}|Screenshot_\d{8})\.(?:png|jpg)")
FORMS = ("short", "sentence", "detail")


def sources(pictures: list[dict]) -> str:
    lines = ["| File | Source | Author | Licence |", "|---|---|---|---|"]
    for p in pictures:
        page = "Generator" if p["generated"] else "Wikimedia Commons"
        lines.append(
            f"| [{p['file']}](pictures/{p['file']}) | [{page}]({p['source']}) "
            f"| {p['author']} | {p['licence']} |"
        )
    return "\n".join(lines)


def check_pictures(pictures: list[dict], folder: Path) -> None:
    names = [p["file"] for p in pictures]
    if len(names) != 60 or len(set(n.casefold() for n in names)) != 60:
        raise ValueError("expected 60 distinct picture names")
    if set(names) != {f.name for f in folder.iterdir()}:
        raise ValueError("pictures.yaml and the pictures folder disagree")
    if sum(bool(PHONE.fullmatch(n)) for n in names) != 30:
        raise ValueError("expected 30 phone names")
    if Counter(p["generated"] for p in pictures) != {True: 35, False: 25}:
        raise ValueError("expected 35 generated pictures and 25 photos")
    for group, count in Counter(p["group"] for p in pictures).items():
        if not group or count < 3:
            raise ValueError(f"group {group!r} needs at least three pictures")

    size = 0
    for p in pictures:
        name = p["file"]
        if (
            not re.fullmatch(r"[a-zA-Z0-9_-]+\.(jpg|png)", name)
            or p["path"] != f"knowledge/pics/{name}"
        ):
            raise ValueError(f"{name}: invalid name or knowledge path")
        for field in ("author", "source", "licence", "description", "kind"):
            if not isinstance(p.get(field), str) or not p[field].strip():
                raise ValueError(f"{name}: missing {field}")
        generated = p["generated"]
        if generated:
            valid = p["source"] == "make_pictures.py" and p["licence"] == "Apache-2.0"
        else:
            valid = (
                p["source"].startswith("https://commons.wikimedia.org/wiki/File:")
                and p["licence"] == "CC0-1.0"
            )
        if not valid or (p["kind"] == "photo") != (not generated):
            raise ValueError(f"{name}: check source, licence and kind")
        path = folder / name
        size += path.stat().st_size
        with Image.open(path) as image:
            expected = "PNG" if generated else "JPEG"
            if (
                max(image.size) > 1024
                or image.format != expected
                or name.endswith(".png") != generated
            ):
                raise ValueError(f"{name}: wrong format or over 1024 pixels")
            image.load()
            if image.getexif() or set(image.info) - {
                "jfif",
                "jfif_version",
                "jfif_unit",
                "jfif_density",
                "dpi",
            }:
                raise ValueError(f"{name}: unexpected metadata")
    if size > 4_000_000:
        raise ValueError("pictures exceed 4 MB")


def check_notes(notes: list[Path], pictures: list[dict]) -> dict[str, str]:
    names = Names((p["path"] for p in pictures), [])
    languages = {}
    shown = set()
    for note in notes:
        parts = split_note(note.read_text(encoding="utf-8"))
        header = load_header(parts.header)
        languages[note.name] = header["language"]
        links = [link for link in body_links(parts.body) if link.embed]
        if header["id"] != note.stem or not links:
            raise ValueError(f"{note}: expected a matching id and a picture")
        for link in links:
            path = names.path_of(
                link.ref, at=f"knowledge/notes/{note.name}", markdown=link.markdown
            )
            if path is None:
                raise ValueError(f"{note}: missing picture {link.ref}")
            shown.add(path)
    if Counter(languages.values()) != {"de": 7, "en": 8} or len(shown) != 25:
        raise ValueError(
            "expected 7 German and 8 English notes showing 25 different pictures"
        )
    return languages


def check_questions(
    questions: list[dict], pictures: list[dict], notes: dict[str, str]
) -> None:
    kinds = {p["file"]: p["kind"] for p in pictures}
    for key in ("id", "query"):
        values = [q[key].strip() for q in questions]
        if "" in values or len(set(values)) != len(questions):
            raise ValueError(f"empty or repeated question {key}")
    counts = Counter()
    covered = set()
    for q in questions:
        answers = q["answers"]
        form = q["form"]
        if not isinstance(answers, list) or bool(answers) != (form in FORMS):
            raise ValueError(f"{q['id']}: wrong answers for {form}")
        if len(set(answers)) != len(answers) or not set(answers) <= kinds.keys():
            raise ValueError(f"{q['id']}: repeated or unknown picture")
        if len({kinds[name] for name in answers}) > 1:
            raise ValueError(f"{q['id']}: cannot assign one picture kind")
        if form == "note" and notes.get(q.get("note")) != q["language"]:
            raise ValueError(f"{q['id']}: expected a note in the question language")
        counts[form, q["language"]] += 1
        covered.update(answers)
    expected = {(form, lang): 15 for form in FORMS for lang in ("de", "en")}
    expected.update(
        {
            ("note", "de"): 7,
            ("note", "en"): 8,
            ("missing", "de"): 8,
            ("missing", "en"): 7,
        }
    )
    if counts != expected:
        raise ValueError(
            "expected 90 balanced picture questions, 15 note questions and 15 missing pictures"
        )
    if covered != kinds.keys():
        raise ValueError(f"no question for {sorted(kinds.keys() - covered)}")


def load(root: Path = ROOT) -> tuple[list[dict], list[Path], list[dict]]:
    pictures = yaml.safe_load((root / "pictures.yaml").read_text(encoding="utf-8"))
    notes = sorted((root / "notes").glob("*.md"))
    questions = yaml.safe_load((root / "questions.yaml").read_text(encoding="utf-8"))
    check_pictures(pictures, root / "pictures")
    languages = check_notes(notes, pictures)
    check_questions(questions, pictures, languages)
    return pictures, notes, questions
