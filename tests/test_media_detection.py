"""The type of a handed-in file: from its bytes, with the name as a hint."""

from __future__ import annotations

import io
import time

import pytest
from PIL import Image

from orchestrator.services import media_detection
from orchestrator.services.media_detection import (
    detect_media,
    is_text_media,
    media_type_for_name,
    preview_for,
    still_image,
)

SVG = b'<svg xmlns="http://www.w3.org/2000/svg"><script>alert(1)</script></svg>'


def picture(kind: str, frames: int = 1) -> bytes:
    images = [Image.new("L", (6, 4), 200 * (i % 2)) for i in range(frames)]
    output = io.BytesIO()
    extra = {"save_all": True, "append_images": images[1:]} if frames > 1 else {}
    images[0].save(output, format=kind, **extra)
    return output.getvalue()


@pytest.mark.parametrize(
    ("name", "data", "media_type", "preview"),
    [
        ("a.png", picture("PNG"), "image/png", "image"),
        ("a.jpg", picture("JPEG"), "image/jpeg", "image"),
        ("a.webp", picture("WEBP"), "image/webp", "image"),
        ("a.gif", picture("GIF", frames=2), "image/gif", "image"),
        ("a.pdf", b"%PDF-1.7\n", "application/pdf", "pdf"),
        ("a.mp3", b"ID3\x04" + b"\0" * 20, "audio/mpeg", "audio"),
        ("a.wav", b"RIFF\0\0\0\0WAVEfmt ", "audio/wav", "audio"),
        ("a.ogg", b"OggS\0\x02" + b"\0" * 22 + b"\x01vorbis", "audio/ogg", "audio"),
        ("a.ogv", b"OggS\0\x02" + b"\0" * 22 + b"\x80theora", "video/ogg", "video"),
        ("a.m4a", b"\0\0\0\x20ftypM4A \0\0", "audio/mp4", "audio"),
        ("a.mp4", b"\0\0\0\x20ftypisom\0\0", "video/mp4", "video"),
        ("a.webm", b"\x1a\x45\xdf\xa3\x9f\x42\x82\x84webm", "video/webm", "video"),
        ("a.mov", b"\0\0\0\x14ftypqt  \0\0", "video/quicktime", None),
        ("a.zip", b"PK\x03\x04\x14\0", "application/zip", None),
        ("a.db", b"SQLite format 3\0", "application/octet-stream", None),
        ("a.md", b"# Report\n", "text/markdown", "markdown"),
        ("a.html", b"<p>part</p>", "text/html", "html"),
        ("a", b"  <!DOCTYPE html><html>", "text/html", "html"),
        ("a.py", b"print('hi')\n", "text/plain", "text"),
        ("a.csv", b"a;b\n1;2\n", "text/csv", "text"),
        ("a.json", b"{}", "application/json", "text"),
        ("a.svg", SVG, "image/svg+xml", None),
        ("a.txt", b'<?xml version="1.0"?>\n<!-- x -->\n' + SVG, "image/svg+xml", None),
        (
            "a.txt",
            b'\xef\xbb\xbf<?xml version="1.0" encoding="UTF-8"?>\n'
            b"<!-- Made - with -- a <tool> -->\n<!---->\n"
            b'<!DOCTYPE svg PUBLIC "-//W3C//DTD SVG 1.1//EN" "svg11.dtd">\n' + SVG,
            "image/svg+xml",
            None,
        ),
        ("a.html", b"<!-- 1 -->\n" * 9 + SVG, "image/svg+xml", None),
        ("a.txt", b"<!--" + b"licence " * 300 + b"-->" + SVG, "image/svg+xml", None),
        ("a.log", b"\x1b[32mok\x1b[0m\n", "text/plain", "text"),
    ],
)
def test_the_bytes_decide(name, data, media_type, preview):
    detected = detect_media(data, name)

    assert detected.media_type == media_type
    assert preview_for(detected.media_type) == preview


@pytest.mark.parametrize(
    ("name", "data", "media_type"),
    [
        ("a.png", b"<script>alert(1)</script>", "text/plain"),
        ("a.html", picture("PNG"), "image/png"),
        ("a.pdf", b"PK\x03\x04", "application/zip"),
        ("a.mp4", b"\0\1\2\3", "application/octet-stream"),
    ],
)
def test_a_name_never_makes_a_file_something_it_is_not(name, data, media_type):
    assert detect_media(data, name).media_type == media_type


def test_an_office_file_is_named_by_its_suffix_only_when_it_is_an_archive():
    assert "wordprocessingml" in detect_media(b"PK\x03\x04", "a.docx").media_type
    assert detect_media(b"plain", "a.docx").media_type == "text/plain"


@pytest.mark.parametrize(
    ("data", "charset"),
    [
        ("Größe".encode(), "utf-8"),
        ("Größe".encode("utf-8-sig"), "utf-8"),
        ("Größe;1".encode("windows-1252"), "windows-1252"),
        ("Größe".encode("utf-16"), "utf-16"),
    ],
)
def test_text_in_another_encoding_is_still_text(data, charset):
    text, found = media_detection.decode_text(data)

    assert (text.split(";")[0], found) == ("Größe", charset)
    assert detect_media(data, "a.csv").charset == charset


def test_only_a_still_picture_goes_to_a_model():
    assert still_image(picture("PNG")) == ("image/png", 6, 4)
    assert still_image(picture("GIF", frames=2)) is None
    assert still_image(SVG) is None
    assert detect_media(picture("GIF", frames=2)).animated


def test_a_picture_over_the_bounds_is_broken_not_unknown(monkeypatch):
    monkeypatch.setattr(media_detection, "MAX_IMAGE_PIXELS", 6 * 4)
    assert detect_media(picture("PNG")).width == 6
    # Two frames of the same size: the bound covers all of them together.
    assert detect_media(picture("GIF", frames=2)).broken_image
    assert detect_media(picture("PNG"), image_limit=10).broken_image


@pytest.mark.parametrize(
    ("name", "media_type"),
    [
        ("output/report.md", "text/markdown"),
        ("REPORT.PDF", "application/pdf"),
        ("deploy/Dockerfile", "text/plain"),
        ("notes.d/plain", None),
        ("a.unknown", None),
    ],
)
def test_a_name_suggests_a_type(name, media_type):
    assert media_type_for_name(name) == media_type


def test_what_can_be_read_as_text():
    assert is_text_media("text/plain; charset=utf-8")
    assert is_text_media("application/json")
    assert is_text_media("image/svg+xml")
    assert not is_text_media("application/pdf")
    assert not is_text_media(None)
    assert preview_for("text/plain; charset=utf-8") == "text"


@pytest.mark.parametrize(
    "unit",
    [
        b"<!---->",
        b"<!-->",
        b"<!-- --> ",
        b"<!-- a -->\n",
        b"<!--",
        b"-->",
        b"<!-",
        b" ",
        b"<?xml ",
        b"<?xml?>",
        b"<!DOCTYPE svg ",
        b"<!DOCTYPE svg><!---->",
        b"<!doctype  ",
    ],
)
@pytest.mark.parametrize("start", [b"", b"<?xml?>", b"<!--", b"<!doctype"])
def test_no_text_makes_the_detection_slow(start, unit):
    """The detection runs on the event loop. Empty comments used to be read in
    every possible split: 840 bytes took most of a second, 2 KB over 20."""
    for size in (840, 4096, 64 * 1024):
        data = (start + unit * (size // len(unit) + 1))[:size]
        began = time.perf_counter()
        detect_media(data, "notes")
        assert time.perf_counter() - began < 0.25, size
