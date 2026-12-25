"""Which files of a cloud folder were not uploaded yet, by name.

rclone keeps one JSON file per cached file under ``<cache>/vfsMeta``. Its
``Dirty`` is true from the first write until the upload succeeded, also
inside the write-back delay, and it outlives the process. So the list is
right whether or not a rclone runs. (``vfs/stats`` agrees: ``uploadsQueued``
counts a file from the moment it is closed, not once the delay is over;
measured with rclone 1.74.3.)
"""

from __future__ import annotations

import json
import re
from typing import Any

#: One line per folder: the marker, a space, a JSON object
#: ``{folder, count, files}`` (``count`` null: could not be read).
UPLOADS_WAITING = "__SRW_RCLONE_UPLOADS_WAITING__"
UPLOADS_LOST = "__SRW_RCLONE_UPLOADS_LOST__"

#: Names listed per folder; ``count`` is always the whole number.
LISTED_FILES = 100

_LINE = re.compile(
    rf"^({re.escape(UPLOADS_WAITING)}|{re.escape(UPLOADS_LOST)}) (\{{.*\}})$",
    re.MULTILINE,
)

#: ``python3 -c … <marker> <cache dir> <folder> <root inside the remote>``.
#: Prints nothing for a folder with nothing left to upload.
LIST_UPLOADS_PY = f"""
import json, os, sys
marker, cache, folder, root = sys.argv[1:5]
base = os.path.join(cache, "vfsMeta")
files, count = [], 0
def failed(error):
    raise error
try:
    for where, _, names in os.walk(base, onerror=failed) if os.path.isdir(base) else ():
        for name in sorted(names):
            path = os.path.join(where, name)
            with open(path, encoding="utf-8", errors="replace") as handle:
                try:
                    dirty = json.loads(handle.read(65536)).get("Dirty") is True
                except (ValueError, AttributeError):
                    dirty = False
            if not dirty:
                continue
            count += 1
            inside = os.path.relpath(path, base).split(os.sep, 1)[-1]
            prefix = root.strip("/") + "/"
            if prefix != "/" and inside.startswith(prefix):
                inside = inside[len(prefix):]
            if len(files) < {LISTED_FILES}:
                files.append(inside[:400])
except OSError:
    count = None
if count != 0:
    print(marker, json.dumps(dict(folder=folder, count=count, files=files)))
"""


def _as_text(name: Any) -> str:
    """A name that can be sent and stored: a file's name can be any bytes."""
    return str(name).encode("utf-8", "replace").decode().replace("\0", "?")


def folder_uploads(folder: Any, count: Any, files: Any = None) -> dict[str, Any]:
    """One folder's entry, as the End response and the thread's record
    carry it."""
    known = type(count) is int and count >= 0
    names = files if isinstance(files, list) else []
    return {
        "folder": _as_text(folder or ""),
        "count": count if known else None,
        "files": [_as_text(name) for name in names if isinstance(name, str)][
            :LISTED_FILES
        ],
    }


def read_uploads(output: Any, marker: str) -> list[dict[str, Any]]:
    """The entries a script printed with ``marker``."""
    found = []
    for kind, body in _LINE.findall(str(output or "")):
        if kind != marker:
            continue
        try:
            entry = json.loads(body)
        except ValueError:
            continue
        found.append(
            folder_uploads(entry.get("folder"), entry.get("count"), entry.get("files"))
        )
    return found


class CloudUploadsWaiting(RuntimeError):
    """End must wait: files written to a cloud folder are not uploaded yet."""

    def __init__(self, folders: list[dict[str, Any]]) -> None:
        self.folders = folders
        super().__init__(
            "uploads still pending: "
            + ", ".join(
                f"{entry['folder']} ({'?' if entry['count'] is None else entry['count']})"
                for entry in folders
            )
        )


__all__ = [
    "LISTED_FILES",
    "LIST_UPLOADS_PY",
    "UPLOADS_LOST",
    "UPLOADS_WAITING",
    "CloudUploadsWaiting",
    "folder_uploads",
    "read_uploads",
]
