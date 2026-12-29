"""What a file a worker handed in really is, and how a person can look at it.

Two questions, answered apart on purpose:

* :func:`detect_media` reads the BYTES. Its answer decides the type a file is
  served and recorded as. A declared type or a file name never decides whether
  something is an image, a PDF, a recording or text; a name only says which
  kind of text it is, and all text is served as ``text/plain`` anyway.
* :func:`media_type_for_name` reads the NAME, for listings that have not
  opened the file. It is a hint, and nothing is served on its word.

:data:`Preview` is the closed list of ways the job result page can show a
file. Everything off that list, SVG included (it can carry scripts), is a
download.
"""

from __future__ import annotations

import io
import re
import warnings
from dataclasses import dataclass
from typing import Literal

from PIL import Image

Preview = Literal["image", "markdown", "text", "pdf", "html", "audio", "video"]

IMAGE_LIMIT_BYTES = 8 * 1024 * 1024
MAX_IMAGE_PIXELS = 40_000_000
IMAGE_MEDIA_TYPES = {
    "PNG": "image/png",
    "JPEG": "image/jpeg",
    "GIF": "image/gif",
    "WEBP": "image/webp",
}
OCTET_STREAM = "application/octet-stream"
SVG = "image/svg+xml"

_PREVIEWS: dict[str, Preview] = {
    **dict.fromkeys(IMAGE_MEDIA_TYPES.values(), "image"),
    "application/pdf": "pdf",
    "text/markdown": "markdown",
    "text/html": "html",
    "audio/aac": "audio",
    "audio/flac": "audio",
    "audio/mp4": "audio",
    "audio/mpeg": "audio",
    "audio/ogg": "audio",
    "audio/wav": "audio",
    "video/mp4": "video",
    "video/ogg": "video",
    "video/webm": "video",
}
_TEXT_APPLICATION_TYPES = frozenset(
    {
        "application/json",
        "application/toml",
        "application/x-ndjson",
        "application/xml",
        "application/yaml",
    }
)

_SUFFIX_TYPES = {
    "md": "text/markdown",
    "markdown": "text/markdown",
    "html": "text/html",
    "htm": "text/html",
    "csv": "text/csv",
    "tsv": "text/tab-separated-values",
    "css": "text/css",
    "js": "text/javascript",
    "mjs": "text/javascript",
    "diff": "text/x-diff",
    "patch": "text/x-diff",
    "json": "application/json",
    "jsonl": "application/x-ndjson",
    "ndjson": "application/x-ndjson",
    "toml": "application/toml",
    "xml": "application/xml",
    "yaml": "application/yaml",
    "yml": "application/yaml",
    "svg": SVG,
    "png": "image/png",
    "jpg": "image/jpeg",
    "jpeg": "image/jpeg",
    "gif": "image/gif",
    "webp": "image/webp",
    "pdf": "application/pdf",
    "aac": "audio/aac",
    "flac": "audio/flac",
    "m4a": "audio/mp4",
    "mp3": "audio/mpeg",
    "oga": "audio/ogg",
    "ogg": "audio/ogg",
    "opus": "audio/ogg",
    "wav": "audio/wav",
    "m4v": "video/mp4",
    "mkv": "video/x-matroska",
    "mov": "video/quicktime",
    "mp4": "video/mp4",
    "ogv": "video/ogg",
    "webm": "video/webm",
    "docx": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
    "odp": "application/vnd.oasis.opendocument.presentation",
    "ods": "application/vnd.oasis.opendocument.spreadsheet",
    "odt": "application/vnd.oasis.opendocument.text",
    "pptx": "application/vnd.openxmlformats-officedocument.presentationml.presentation",
    "xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    "zip": "application/zip",
}
_PLAIN_TEXT_SUFFIXES = frozenset(
    "adoc bash bat c cc cfg cjs conf cpp cs env fish go gradle graphql h hpp ini "
    "ipynb java jsx kt less lock log lua php pl properties proto ps1 py r rb rs rst "
    "scala scss sh sql srt swift tex tf ts tsx txt vtt vue zsh".split()
)
_PLAIN_TEXT_NAMES = frozenset(
    {"changelog", "containerfile", "dockerfile", "license", "makefile", "readme"}
)
_OFFICE_TYPES = frozenset(
    value for value in _SUFFIX_TYPES.values() if value.startswith("application/vnd.")
)

#: Bytes that occur in text: the printable range plus tab, the line breaks,
#: and the bell, backspace and escape of a captured terminal.
_TEXT_BYTES = bytes({7, 8, 9, 10, 11, 12, 13, 27} | set(range(0x20, 0x100)))
#: Runs on the first :data:`_HEAD_CHARS` only. A comment stops at its first
#: ``-->``: when it could also run over the next ones, a file of empty comments
#: was tried in every split and held the event loop for a minute.
_HEAD_CHARS = 4096
_SVG_START = re.compile(
    r"\s{0,256}(?:<\?xml[^>]{0,512}>\s{0,256})?"
    r"(?:<!--(?:(?!-->).)*-->\s{0,256})*"
    r"(?:<!DOCTYPE\s+svg[^>]{0,512}>\s{0,256})?<svg[\s>]",
    re.IGNORECASE | re.DOTALL,
)
_HTML_START = re.compile(r"\s{0,256}<(?:!doctype\s+html|html)[\s>]", re.IGNORECASE)


@dataclass(frozen=True, slots=True)
class DetectedMedia:
    """One file's type as its bytes show it."""

    media_type: str
    width: int | None = None
    height: int | None = None
    #: More than one frame: a recording rather than a still.
    animated: bool = False
    #: Set exactly when the bytes are text, in the encoding they decode with.
    charset: str | None = None
    #: The bytes start like an image but are not one we would decode: damaged,
    #: or larger than the pixel bound.
    broken_image: bool = False


def preview_for(media_type: str | None) -> Preview | None:
    """How the result page can show this type; ``None`` means download only."""
    if not media_type:
        return None
    base = media_type.split(";", 1)[0].strip().lower()
    if base in _PREVIEWS:
        return _PREVIEWS[base]
    if base.startswith("text/") or base in _TEXT_APPLICATION_TYPES:
        return "text"
    return None


def is_text_media(media_type: str | None) -> bool:
    """Whether a file of this type can be read as text (SVG source included)."""
    base = (media_type or "").split(";", 1)[0].strip().lower()
    return base == SVG or preview_for(base) in ("markdown", "html", "text")


def media_type_for_name(name: str) -> str | None:
    """The type a file name suggests, or ``None`` when it suggests nothing."""
    base = name.rsplit("/", 1)[-1].lower()
    if base in _PLAIN_TEXT_NAMES:
        return "text/plain"
    if "." not in base:
        return None
    suffix = base.rsplit(".", 1)[-1]
    if suffix in _PLAIN_TEXT_SUFFIXES:
        return "text/plain"
    return _SUFFIX_TYPES.get(suffix)


def decode_text(data: bytes) -> tuple[str, str] | None:
    """``(text, charset)`` when the bytes are text, else ``None``."""
    if data.startswith((b"\xff\xfe", b"\xfe\xff")):
        try:
            return data.decode("utf-16"), "utf-16"
        except UnicodeDecodeError:
            return None
    if data.translate(None, _TEXT_BYTES):
        return None
    try:
        return data.decode("utf-8-sig"), "utf-8"
    except UnicodeDecodeError:
        # A spreadsheet export or an old log: no control bytes, not UTF-8.
        return data.decode("windows-1252", errors="replace"), "windows-1252"


def _image(data: bytes, max_bytes: int) -> tuple[str, int, int, int] | None:
    """``(type, width, height, frames)`` of a decodable image within bounds.

    The pixel bound covers all frames together, so an animation cannot hide a
    large decode behind a small first frame.
    """
    if not data or len(data) > max_bytes:
        return None
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("error", Image.DecompressionBombWarning)
            with Image.open(io.BytesIO(data)) as image:
                media_type = IMAGE_MEDIA_TYPES.get(str(image.format or "").upper())
                width, height = image.size
                if (
                    media_type is None
                    or width <= 0
                    or height <= 0
                    or width * height > MAX_IMAGE_PIXELS
                ):
                    return None
                frames = int(getattr(image, "n_frames", 1))
                if width * height * frames > MAX_IMAGE_PIXELS:
                    return None
                image.verify()
    except Exception:  # noqa: BLE001 -- untrusted bytes: any failure is "not an image"
        return None
    return media_type, width, height, frames


def still_image(data: bytes) -> tuple[str, int, int] | None:
    """``(type, width, height)`` of one still raster image a model may be sent.

    Animations are refused: a still is a bounded amount of material, a frame
    count is not.
    """
    info = _image(data, IMAGE_LIMIT_BYTES)
    if info is None or info[3] != 1:
        return None
    return info[:3]


def image_signature(data: bytes) -> str | None:
    """Identify a raster container without expanding its pixels."""
    if data.startswith(b"\x89PNG\r\n\x1a\n"):
        return "image/png"
    if data.startswith(b"\xff\xd8\xff"):
        return "image/jpeg"
    if data.startswith((b"GIF87a", b"GIF89a")):
        return "image/gif"
    if data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        return "image/webp"
    return None


def _container_type(data: bytes, named: str | None) -> str | None:
    """PDF, audio, video and archives, by signature."""
    if data[:1024].lstrip().startswith(b"%PDF-"):
        return "application/pdf"
    if data[:4] == b"RIFF" and data[8:12] == b"WAVE":
        return "audio/wav"
    if data[:4] == b"fLaC":
        return "audio/flac"
    if data[:4] == b"OggS":
        return "video/ogg" if b"theora" in data[:512] else "audio/ogg"
    if data[4:8] == b"ftyp":
        brand = data[8:12]
        if brand in (b"M4A ", b"M4B "):
            return "audio/mp4"
        if brand == b"qt  ":
            return "video/quicktime"
        if brand in (b"avif", b"avis", b"heic", b"heix", b"mif1", b"msf1"):
            return OCTET_STREAM
        return "video/mp4"
    if data[:4] == b"\x1a\x45\xdf\xa3":
        return "video/webm" if b"webm" in data[:64] else "video/x-matroska"
    if data[:3] == b"ID3" or data[:2] in (
        b"\xff\xfb",
        b"\xff\xfa",
        b"\xff\xf3",
        b"\xff\xf2",
    ):
        return "audio/mpeg"
    if data[:2] in (b"\xff\xf1", b"\xff\xf9"):
        return "audio/aac"
    if data[:4] == b"PK\x03\x04":
        # An Office file is a ZIP archive; which one, only the name says.
        return named if named in _OFFICE_TYPES else "application/zip"
    return None


def detect_media(
    data: bytes, name: str = "", *, image_limit: int = IMAGE_LIMIT_BYTES
) -> DetectedMedia:
    """What these bytes are. ``name`` only tells one kind of text from another."""
    named = media_type_for_name(name)
    if image_signature(data):
        info = _image(data, image_limit)
        if info is None:
            return DetectedMedia(OCTET_STREAM, broken_image=True)
        media_type, width, height, frames = info
        return DetectedMedia(media_type, width, height, animated=frames > 1)
    container = _container_type(data, named)
    if container is not None:
        return DetectedMedia(container)
    decoded = decode_text(data)
    if decoded is None:
        return DetectedMedia(OCTET_STREAM)
    text, charset = decoded
    head = text[:_HEAD_CHARS]
    if named == SVG or _SVG_START.match(head):
        return DetectedMedia(SVG, charset=charset)
    if named is not None and preview_for(named) in ("markdown", "html", "text"):
        return DetectedMedia(named, charset=charset)
    if _HTML_START.match(head):
        return DetectedMedia("text/html", charset=charset)
    return DetectedMedia("text/plain", charset=charset)


__all__ = [
    "DetectedMedia",
    "IMAGE_LIMIT_BYTES",
    "IMAGE_MEDIA_TYPES",
    "MAX_IMAGE_PIXELS",
    "OCTET_STREAM",
    "Preview",
    "SVG",
    "decode_text",
    "detect_media",
    "is_text_media",
    "media_type_for_name",
    "preview_for",
    "still_image",
]
