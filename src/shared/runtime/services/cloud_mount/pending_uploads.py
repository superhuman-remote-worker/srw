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
import shlex
from collections.abc import Mapping
from typing import Any

#: One line per folder: the marker, a space, a JSON object
#: ``{folder, count, files}`` (``count`` null: could not be read).
UPLOADS_WAITING = "__SRW_RCLONE_UPLOADS_WAITING__"
UPLOADS_LOST = "__SRW_RCLONE_UPLOADS_LOST__"

#: One line for the whole of :data:`UNSENT_FILES_DIR`: the marker, a space, a
#: JSON object ``{listed_at, folders}``: when the look began (nanoseconds, by the
#: workspace's clock), and a ``{folder, count, files, kept_in}`` for each
#: directory. No line: nobody could look.
PUT_ASIDE = "__SRW_PUT_ASIDE__"

#: Where, in the home folder, the files of a retired cloud folder go that were
#: never uploaded. Outside the workspace directory, which goes into Git.
UNSENT_FILES_DIR = "unsent-cloud-files"

#: Names listed per folder; ``count`` is always the whole number.
LISTED_FILES = 100
#: Characters kept of a name.
_NAME_LENGTH = 400
#: Directories listed, the newest ones. One more entry stands for all others.
_LISTED_PLACES = 64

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
                files.append(inside[:{_NAME_LENGTH}])
except OSError:
    count = None
if count != 0:
    print(marker, json.dumps(dict(folder=folder, count=count, files=files)))
"""

#: ``python3 -c … <the home folder's UNSENT_FILES_DIR>``. A directory counts as
#: long as it has a file, and one that cannot be read counts. ``…-cache`` is a
#: client's whole cache: nobody knows which of its files were not uploaded.
_LIST_PUT_ASIDE_PY = rf"""
import json, os, re, stat, sys, time
listed_at = time.time_ns()
root = sys.argv[1]
places = []
for name in os.listdir(root):
    match = re.fullmatch(r"(.+?)-(\d{{8}}T\d{{6}}Z(?:-\d+)?)(-cache)?", name)
    if not match or not name.isprintable():
        continue
    try:
        if not stat.S_ISDIR(os.lstat(os.path.join(root, name)).st_mode):
            continue
    except FileNotFoundError:
        continue
    except OSError:
        pass
    places.append((match[2], name, match[1], match[3]))
def failed(error):
    raise error
found = []
for _, name, folder, cache in sorted(places, key=lambda place: place[:2], reverse=True):
    place = os.path.join(root, name)
    files, count = [], 0
    try:
        for where, folders, names in os.walk(place, onerror=failed):
            folders.sort()
            for file in sorted(names):
                count += 1
                if not cache and len(files) < {LISTED_FILES}:
                    files.append(os.path.relpath(os.path.join(where, file), place)[:{_NAME_LENGTH}])
    except OSError:
        count = None
    if count == 0:
        continue
    if len(found) == {_LISTED_PLACES}:
        found.append(dict(folder="{UNSENT_FILES_DIR}", count=None, files=[],
                          kept_in="~/{UNSENT_FILES_DIR}/"))
        break
    found.append(dict(folder=folder, count=None if cache else count, files=files,
                      kept_in="~/{UNSENT_FILES_DIR}/" + name))
print("{PUT_ASIDE}", json.dumps(dict(listed_at=listed_at, folders=found[::-1])))
"""
#: Says what the home folder has (:data:`PUT_ASIDE`): whoever moved the files,
#: and until the person has taken them. ``$1``: its UNSENT_FILES_DIR; empty for
#: a Delete, which nobody asks. For ``sh`` too. Never fails, and says nothing when
#: it cannot look: that is not the same as an empty directory. Only a home folder
#: that can be listed shows that it has no such directory.
LIST_PUT_ASIDE_SHELL = f"""_srw_list_put_aside() {{
  if [ -z "$1" ] || [ -L "$1" ]; then return 0; fi
  _srw_now=$(date +%s || true)000000000
  if _srw_there=$(find "${{1%/*}}/." -maxdepth 1 -name "${{1##*/}}" 2>/dev/null) && [ -z "$_srw_there" ]; then
    printf '{PUT_ASIDE} {{"listed_at": %s, "folders": []}}\\n' "$_srw_now"
    return 0
  fi
  timeout 10 python3 -c {shlex.quote(_LIST_PUT_ASIDE_PY)} "$1" 2>/dev/null || true
}}
"""


def _as_text(name: Any) -> str:
    """A name that can be sent and stored: a file's name can be any bytes."""
    text = str(name)[:_NAME_LENGTH].encode("utf-8", "replace").decode()
    return text.replace("\0", "?")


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


def put_aside_entries(listed: Any) -> list[dict[str, Any]]:
    """What the home folder has, as the thread's record carries it.

    Raises ``ValueError`` for a list that is too long, and for an entry
    without a place below :data:`UNSENT_FILES_DIR`.
    """
    if not isinstance(listed, list) or len(listed) > _LISTED_PLACES + 1:
        raise ValueError("folders must be a list")
    entries = []
    for entry in listed:
        place = entry.get("kept_in") if isinstance(entry, Mapping) else None
        if (
            not isinstance(place, str)
            or not place.isprintable()
            or len(place) > 320
            or not place.startswith(f"~/{UNSENT_FILES_DIR}/")
            or ".." in place.split("/")
        ):
            raise ValueError("an entry must name a place in the home folder")
        uploads = folder_uploads(
            entry.get("folder"), entry.get("count"), entry.get("files")
        )
        entries.append({**uploads, "kept_in": place})
    return entries


def put_aside_list(said: Any) -> dict[str, Any]:
    """A list of what the home folder has: ``{listed_at, folders}``. Without a
    time (None) it is not known to be all there is.

    Raises ``ValueError`` for a list that cannot be one.
    """
    if not isinstance(said, Mapping):
        raise ValueError("a list must be an object")
    listed_at = said.get("listed_at")
    if listed_at is not None and not (
        type(listed_at) is int and 0 < listed_at < 1 << 63
    ):
        raise ValueError("listed_at must be a time in nanoseconds")
    return {"listed_at": listed_at, "folders": put_aside_entries(said.get("folders"))}


def read_put_aside(output: Any) -> dict[str, Any] | None:
    """What :data:`LIST_PUT_ASIDE_SHELL` said the home folder has
    (:func:`put_aside_list`); None when it said nothing."""
    for line in reversed(str(output or "").splitlines()):
        if line.startswith(f"{PUT_ASIDE} "):
            try:
                return put_aside_list(json.loads(line[len(PUT_ASIDE) :]))
            except ValueError:
                return None
    return None


def with_put_aside(
    known: list[dict[str, Any]], found: list[dict[str, Any]], *, newest: bool
) -> list[dict[str, Any]]:
    """What the home folder has, after a list ``found`` it. Only the ``newest``
    list shows that files are gone: any other adds what is not ``known``."""
    if newest:
        return list(found)
    kept = [entry for entry in known if entry.get("kept_in")]
    places = {entry["kept_in"] for entry in kept}
    return kept + [entry for entry in found if entry["kept_in"] not in places]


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
    "LIST_PUT_ASIDE_SHELL",
    "LIST_UPLOADS_PY",
    "UNSENT_FILES_DIR",
    "UPLOADS_LOST",
    "UPLOADS_WAITING",
    "CloudUploadsWaiting",
    "folder_uploads",
    "put_aside_entries",
    "put_aside_list",
    "read_put_aside",
    "read_uploads",
    "with_put_aside",
]
