"""Resolve a note's links against the files on either side of a move."""

from __future__ import annotations

import posixpath
import re
import unicodedata
from collections import defaultdict
from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass
from functools import cache
from itertools import groupby
from urllib.parse import quote, unquote

import yaml

from shared.runtime.knowledge.note_changes import RESERVED_FIELDS
from shared.runtime.knowledge.note_header import _Loader, split_note, storable_text


@dataclass(frozen=True)
class Named:
    path: str
    id: str
    aliases: tuple[str, ...] = ()


def _fold(value: str) -> str:
    return unicodedata.normalize("NFC", value).casefold()


def file_words(text: str) -> str:
    """The words of a path or a label, and the parts of loginFlow2 beside it."""
    words = []
    for keep, chars in groupby(
        unicodedata.normalize("NFC", text), lambda c: c.isalpha() or c.isdigit()
    ):
        if not keep:
            continue
        word = "".join(chars)
        words.append(word)
        start = 0
        for i in range(1, len(word)):
            left, right = word[i - 1], word[i]
            capital = left.islower() and right.isupper()
            if capital or left.isdigit() != right.isdigit():
                words.append(word[start:i])
                start = i
        if start:
            words.append(word[start:])
    return unicodedata.normalize("NFC", " ".join(words).lower())


def _stem(name: str) -> str:
    return name[:-3] if name[-3:].lower() == ".md" else name


def _decoded(ref: str, markdown: bool) -> str:
    if not markdown:
        return ref
    return unquote(_ESCAPE.sub(r"\1", ref) if "\\" in ref else ref)


_STRENGTH = {"alias": 1, "id": 2, "name": 3, "relative": 4, "root": 4, "repo": 4}


def _base(target: str, root: str) -> str:
    if root and _fold(target.lstrip("/")).startswith(_fold(root) + "/"):
        return "repo"
    return "root" if target.startswith("/") else "relative"


def _inside(target: str, at: str, root: str) -> bool:
    if ".." not in target or (root and not at.startswith(root + "/")):
        return True
    base = _base(target, root)
    folder = {"relative": posixpath.dirname(at), "repo": "", "root": root}[base]
    path = posixpath.normpath(posixpath.join(folder, target.lstrip("/")))
    if not root:
        return path != ".." and not path.startswith("../")
    return _fold(path).startswith(_fold(root) + "/")


class Names:
    """The files of the knowledge folder and what they are called."""

    def __init__(
        self,
        files: Iterable[str],
        notes: Iterable[Named],
        *,
        root: str | None = "knowledge",
    ):
        self.root = (root or "").strip("/")
        self._prefix = self.root + "/" if self.root else ""
        self._paths: dict[str, list[str]] = defaultdict(list)
        self._ends: dict[str, list[str]] = defaultdict(list)
        self._files: dict[str, list[str]] = defaultdict(list)
        self._ids: dict[str, list[str]] = defaultdict(list)
        self._aliases: dict[str, set[str]] = defaultdict(set)
        prefix = _fold(self._prefix)
        for path in sorted(set(files), key=lambda p: (len(_fold(p)), _fold(p), p)):
            key = _fold(path)
            self._paths[key].append(path)
            self._files[_stem(posixpath.basename(key))].append(path)
            parts = key.removeprefix(prefix).split("/")
            for i in range(len(parts) - 1):
                self._ends["/".join(parts[i:])].append(path)
        for note in notes:
            self._ids[_fold(note.id)].append(note.path)
            for alias in note.aliases:
                self._aliases[_fold(alias)].add(note.path)

    def path_of(self, ref: str, *, at: str, markdown: bool) -> str | None:
        return self._lookup(ref, at, markdown)[0]

    def _lookup(self, ref: str, at: str, markdown: bool) -> tuple[str | None, str]:
        if not ref or ref.startswith("#") or _external(ref):
            return None, ""
        target = _decoded(ref, markdown)
        folder = posixpath.dirname(at)
        if markdown or "/" in target:
            if not _inside(target, at, self.root):
                return None, ""
            rooted = target.lstrip("/")
            options = []
            if not target.startswith("/"):
                options.append(("relative", posixpath.join(folder, target)))
            if _base(target, self.root) == "repo":
                options.append(("repo", rooted))
            options.append(("root", self._prefix + rooted))
            for style, path in options:
                path = posixpath.normpath(path)
                choices = [path]
                if not markdown and not path.lower().endswith(".md"):
                    choices.append(path + ".md")
                for choice in choices:
                    found = self._paths.get(_fold(choice))
                    if found:
                        return found[0], style
            if not markdown:
                key = _fold(rooted)
                for suffix in (key, key + ".md"):
                    matches = self._ends.get(suffix, ())
                    if len(matches) == 1:
                        return matches[0], "root"
                return None, ""

        name = _stem(posixpath.basename(target))
        key = _fold(name)
        files = self._files.get(key)
        if files and markdown and not target.lower().endswith(".md"):
            files = [p for p in files if not p.lower().endswith(".md")]
        if files:
            local = _fold(folder) + "/"
            return next(
                (p for p in files if _fold(p).startswith(local)), files[0]
            ), "name"

        if not markdown or target.lower().endswith(".md"):
            ids = self._ids.get(key)
            if ids:
                return min(ids), "id"
            aliases = self._aliases.get(key)
            if aliases and len(aliases) == 1:
                return next(iter(aliases)), "alias"
        return None, ""

    def _spelling(self, link: Link, at: str, path: str, style: str) -> str | None:
        original = _decoded(link.ref, link.markdown)
        root = path.removeprefix(self._prefix)
        if style == "relative":
            name = posixpath.relpath(path, posixpath.dirname(at))
            if (
                original.startswith("./")
                or (not link.markdown and "/" not in name)
                or (link.markdown and ":" in name.partition("/")[0])
            ) and not name.startswith("../"):
                name = "./" + name
        elif style == "repo":
            name = path
        elif style == "root":
            name = root
        else:
            name = posixpath.basename(path)
            if len(self._files[_fold(_stem(name))]) > 1:
                name = root if "/" in root else path
        if original.startswith("/"):
            name = "/" + name
        # A shorter spelling may itself be captured, even a path from
        # knowledge/ if there is another such path below this note.
        candidates = (name,) if link.markdown else (name, root, path, "/" + path)
        for candidate in candidates:
            if not link.markdown and not original.lower().endswith(".md"):
                candidate = _stem(candidate)
            if link.markdown:
                if re.search(r"%[0-9a-fA-F]{2}", link.ref):
                    candidate = quote(candidate, safe="/")
                else:
                    unsafe = r"[%#?<>]" if link.angle else r"[%#?<>\s()\[\]\"]"
                    candidate = re.sub(unsafe, lambda m: quote(m[0]), candidate)
            elif any(c in candidate for c in "[]#|"):
                continue
            if self.path_of(candidate, at=at, markdown=link.markdown) == path:
                return candidate
        return None


@dataclass(frozen=True)
class Link:
    """Offsets refer to the body or to one decoded YAML value."""

    ref: str
    markdown: bool
    start: int = 0
    end: int = 0
    angle: bool = False
    code: bool = False
    related: bool = False
    embed: bool = False
    label: str | None = None

    @property
    def slug(self) -> str:
        return _stem(posixpath.basename(_decoded(self.ref, self.markdown)))

    @property
    def key(self) -> str:
        return storable_text(_fold(self.slug))

    def inside(self, at: str, root: str = "knowledge") -> bool:
        return _inside(_decoded(self.ref, self.markdown), at, root)

    @property
    def looks_like_note(self) -> bool:
        """Only a hint when no file has answered to this name."""
        name = _decoded(self.ref, self.markdown)
        return name.lower().endswith(".md") or (
            not self.markdown and not posixpath.splitext(name)[1]
        )


# A failed match must stop at the next possible opener, also inside
# destinations. Angle destinations allow brackets but never another '<'.
_LINK = re.compile(
    r"\[\[(?P<wiki>[^\[\]\r\n]++)\]\]"
    r"|\[(?P<label>(?:[^\[\]]++|\[[^\[\]]*+\])*+)\]\([ \t\r\n]*+(?:"
    r"<(?P<angle>[^<>\r\n]++)>(?:#[^\s()\[]*+)?"
    r"|(?P<bare>(?:https?://(?:[^/@\s\[\]()]+@)?\[[^\[\]\s()]++\])?"
    r"(?:[^\s()\[]++|\([^()\[]*+\))*+)"
    r'|(?P<loose>[^()\[\r\n"]++)'
    r""")(?:[ \t\r\n]*+(?<=[ \t\r\n])(?:"[^"\r\n]*+"|'[^'\r\n]*+'|\([^\r\n()]*+\)))?[ \t\r\n]*+\)""",
    re.IGNORECASE,
)
_SCHEME = re.compile(r"[a-zA-Z][a-zA-Z0-9+.\-]*:(?!\s)")
_FENCE = re.compile(
    r"(?:[ \t]*>[ \t]*)*+[ \t]*(?:(?:[-*+]|\d{1,9}[.)])[ \t]+)?(`{3,}|~{3,})(.*)"
)
_BLOCK_START = re.compile(r"[ \t]*(?:[-*+][ \t]|\d{1,9}[.)][ \t]|#{1,6}[ \t]|\|)")
_TICKS = re.compile(r"\\[\\`]|`+")
_ESCAPE = re.compile(r"\\([!-/:-@\[-\x60{-~])")
_INDENT = re.compile(r" {4}| {0,3}\t")
_CONTAINER = re.compile(r"[ \t]*(?:>|(?:[-*+]|\d{1,9}[.)])[ \t])")


def _external(ref: str) -> bool:
    return ref.startswith("//") or bool(_SCHEME.match(ref))


def _inline_code(body: str, start: int, end: int, mask: bytearray) -> None:
    # Pair runs by width once. Trying every opener against all later
    # backticks is quadratic when none has a partner.
    runs = [m for m in _TICKS.finditer(body, start, end) if body[m.start()] != "\\"]
    closer = [None] * len(runs)
    by_width = {}
    for i in reversed(range(len(runs))):
        width = runs[i].end() - runs[i].start()
        closer[i] = by_width.get(width)
        by_width[width] = i
    i = 0
    while i < len(runs):
        j = closer[i]
        if j is not None:
            a, b = runs[i].start(), runs[j].end()
            mask[a:b] = b"\1" * (b - a)
            i = j
        i += 1


def _code(body: str) -> bytearray:
    mask = bytearray(len(body))
    if (
        "`" not in body
        and "~~~" not in body
        and "    " not in body
        and "\t" not in body
    ):
        return mask
    start = pos = 0
    fence = ""
    blank = True
    indented = container = False
    for line in body.splitlines(keepends=True):
        end = pos + len(line)
        if not fence and line.strip():
            if (blank or indented) and not container and _INDENT.match(line):
                _inline_code(body, start, pos, mask)
                mask[pos:end] = b"\1" * len(line)
                start = pos = end
                indented = True
                blank = False
                continue
            indented = False
            if _CONTAINER.match(line):
                container = True
            elif not line.startswith((" ", "\t")):
                container = False
        blank = not line.strip()
        match = _FENCE.match(line.removeprefix("\ufeff") if pos == 0 else line)
        marker, rest = match.groups() if match else ("", "")
        if fence or (marker and not (marker[0] == "`" and "`" in rest)):
            if not fence:
                _inline_code(body, start, pos, mask)
                fence = marker
            elif marker.startswith(fence) and not rest.strip():
                fence = ""
            mask[pos:end] = b"\1" * len(line)
            start = end
        elif not line.strip() or _BLOCK_START.match(line):
            _inline_code(body, start, pos, mask)
            start = pos
        pos = end
    _inline_code(body, start, pos, mask)
    return mask


def _target(
    raw: str, start: int, markdown: bool, label: str = "", **options: bool
) -> Link | None:
    if not markdown:
        raw, _, label = raw.partition("|")
        raw = raw.rstrip("\\")
    scan = _ESCAPE.sub("xx", raw) if markdown and "\\" in raw else raw
    raw = raw[: len(scan.partition("#")[0])]
    ref = raw.strip()
    if not ref or _external(ref):
        return None
    start += len(raw) - len(raw.lstrip())
    label = storable_text(" ".join(label.split())[:500])
    if not markdown and options.get("embed") and re.fullmatch(r"\d+(?:x\d+)?", label):
        label = ""
    return Link(ref, markdown, start, start + len(ref), label=label or None, **options)


def _matches(body: str) -> Iterator[re.Match[str]]:
    # Keep offsets in the original text. A linked picture has two
    # destinations, in the label and after it, in that order.
    scan = _ESCAPE.sub("xx", body) if "\\" in body else body
    for match in _LINK.finditer(scan):
        if match["label"] and "[" in match["label"]:
            yield from _LINK.finditer(scan, *match.span("label"))
        yield match


def body_links(body: str, *, related: bool = False) -> list[Link]:
    """Keep examples in the graph, but mark them for lint and edits."""
    mask = _code(body)
    result = []
    matched = False
    for match in _matches(body):
        matched = True
        kind = match.lastgroup
        label = ""
        if match["label"]:
            start, end = match.span("label")
            if match["label"].startswith("!["):
                picture = _LINK.fullmatch(match.string, start + 1, end)
                if picture and picture["label"] is not None:
                    start, end = picture.span("label")
            label = body[start:end]
        link = _target(
            body[slice(*match.span(kind))],
            match.start(kind),
            kind != "wiki",
            label=label,
            angle=kind == "angle",
            embed=match.start() > 0 and body[match.start() - 1] == "!",
            code=bool(mask[match.start()]),
            related=related,
        )
        if link:
            result.append(link)
    if related and not matched:
        link = _target(body, 0, False, related=True)
        if link:
            result.append(link)
    return result


def external_urls(body: str) -> Iterator[str]:
    for match in _matches(body):
        if match["wiki"] or (match.start() and body[match.start() - 1] == "!"):
            continue
        target = body[slice(*match.span(match.lastgroup))].strip()
        if target.startswith(("http://", "https://")):
            yield target


@dataclass(frozen=True)
class _Value:
    """YAML positions preserve comments and spelling, values undo escapes."""

    start: int
    end: int
    text: str
    style: str | None
    related: bool


def _shared_values(root: yaml.Node, structure: list) -> set[yaml.Node]:
    """Protect shared values and keep the keys and types for comparison."""
    shared = set()
    indices = {}

    def record(node: yaml.Node, key: bool = False) -> None:
        if node in indices:
            shared.add(node)
            structure.append(indices[node])
            return
        indices[node] = len(indices)
        if isinstance(node, yaml.ScalarNode):
            structure.append(
                (node.tag, node.value if key or not node.tag.endswith(":str") else None)
            )
        else:
            structure.append((node.tag, len(node.value)))
            if isinstance(node, yaml.MappingNode):
                for name, value in node.value:
                    record(name, True)
                    record(value)
            else:
                for item in node.value:
                    record(item)

    record(root)
    return shared


def _values(header: str, structure: list | None = None) -> Iterator[_Value]:
    if not header:
        return
    try:
        root = yaml.compose(header, Loader=_Loader)
    except (yaml.YAMLError, ValueError, RecursionError):
        return
    if not isinstance(root, yaml.MappingNode):
        return
    seen = _shared_values(root, structure) if structure is not None else set()

    def visit(node: yaml.Node, related: bool) -> Iterator[_Value]:
        if node in seen:  # an anchor can have arbitrarily many aliases
            return
        seen.add(node)
        start, end = node.start_mark.index, node.end_mark.index
        if isinstance(node, yaml.ScalarNode):
            if node.tag.endswith(":str"):
                yield _Value(start, end, storable_text(node.value), node.style, related)
        elif isinstance(node, yaml.SequenceNode):
            # YAML sees an unquoted [[name]] as a list inside a list.
            match = _LINK.match(header, start, end)
            if match and match["wiki"] and match.end() == end:
                yield _Value(start, end, match.group(), "[]", related)
            else:
                for item in node.value:
                    yield from visit(item, related)
        elif isinstance(node, yaml.MappingNode):
            for _, item in node.value:
                yield from visit(item, False)

    for key, value in root.value:
        related = key.value == "related"
        if structure is not None and not related:
            if (
                not isinstance(key, yaml.ScalarNode)
                or key.value.strip().lower() in RESERVED_FIELDS
            ):
                continue
        yield from visit(value, related)


def property_links(properties: Mapping[str, object]) -> Iterator[Link]:
    """Read the decoded header values retained in the note index."""

    def visit(value: object, related: bool) -> Iterator[Link]:
        if isinstance(value, str):
            yield from body_links(value, related=related)
        elif isinstance(value, list):
            # Unquoted [[name]] reaches the JSON header as a nested list.
            match value:
                case [[str(name)]] if "[" not in name and "]" not in name:
                    yield from body_links(f"[[{name}]]", related=related)
                    return
            for item in value:
                yield from visit(item, related)
        elif isinstance(value, dict):
            for item in value.values():
                yield from visit(item, False)

    for name, value in properties.items():
        yield from visit(value, name == "related")


def link_targets(text: str) -> list[Link]:
    parts = split_note(text)
    result = []
    for value in _values(parts.header):
        result.extend(body_links(value.text, related=value.related))
    result.extend(body_links(parts.body))
    return result


def _splice(text: str, changes: list[tuple[int, int, str]]) -> str:
    if not changes:
        return text
    parts = []
    pos = 0
    for start, end, new in changes:
        parts.extend((text[pos:start], new))
        pos = end
    parts.append(text[pos:])
    return "".join(parts)


def _escape(name: str, style: str | None) -> str:
    if style == "'":
        return name.replace("'", "''")
    if style == '"':
        return name.replace("\\", "\\\\").replace('"', '\\"')
    return name


_YAML_CHAR = re.compile(r"\\(?:x[\da-fA-F]{2}|u[\da-fA-F]{4}|U[\da-fA-F]{8}|.)|.")


def _edit_header(header: str, replacement: Callable[[Link], str | None]) -> str:
    changes = []
    expected = []
    structure = []
    for value in _values(header, structure):
        expected.append(value.text)
        links = body_links(value.text, related=value.related)
        if not links:
            continue
        start = value.start
        raw = header[start : value.end]
        if anchor := re.match(r"&[\w-]+\s+", raw):
            start += anchor.end()
            raw = raw[anchor.end() :]
        if raw.startswith("!"):
            continue
        if value.style in ("'", '"'):
            raw = raw[1:-1]
            start += 1
        elif value.style in (">", "|"):
            first = raw.find("\n") + 1
            raw = raw[first:]
            start += first
        # A folded line or an escaped quote can shift every subsequent
        # position. Match the same links in the file and in the YAML value.
        offsets = None
        if value.style == '"' and "\\" in raw and "\n" not in raw:
            offsets = [m.start() for m in _YAML_CHAR.finditer(raw)] + [len(raw)]
            if len(offsets) != len(value.text) + 1:
                continue
        written = (
            links
            if offsets or raw == value.text
            else body_links(raw, related=value.related)
        )
        if len(links) != len(written):
            continue
        edits = []
        for link, span in zip(links, written):
            left, right = (
                (offsets[span.start], offsets[span.end])
                if offsets
                else (span.start, span.end)
            )
            name = replacement(link)
            if name is None or "\n" in raw[left:right]:
                continue
            encoded = _escape(name, value.style)
            if value.style in (None, "[]"):
                unsafe = (
                    ": " in name
                    or " #" in name
                    or (
                        value.style == "[]"
                        and (
                            any(c in name for c in ",[]{}")
                            or name.startswith(("!", "&", "*", "%", "@", "`", "'", '"'))
                        )
                    )
                )
                if value.text == link.ref and (
                    unsafe
                    or not re.fullmatch(r"[\w./ -]+", name)
                    or name.lower() in ("null", "true", "false")
                    or name[0] in "0123456789-+."
                ):
                    encoded = "'" + _escape(name, "'") + "'"
                elif unsafe:
                    continue
            changes.append((start + left, start + right, encoded))
            edits.append((link.start, link.end, name))
        expected[-1] = _splice(value.text, edits)

    if not changes:
        return header
    changed = _splice(header, changes)
    after = []
    if [v.text for v in _values(changed, after)] != expected or structure != after:
        return header
    return changed


def repoint(
    text: str,
    *,
    at: str,
    now_at: str,
    before: Names,
    after: Names,
    moved: Mapping[str, str],
) -> str:
    """Keep the original file and the strength of the link to it."""

    @cache
    def spelling(ref: str, markdown: bool, angle: bool) -> str | None:
        old, style = before._lookup(ref, at, markdown)
        if old is None:
            return None
        wanted = moved.get(old, old)
        new, via = after._lookup(ref, now_at, markdown)
        # Markdown readers have just one starting point, no fallback, and tell
        # upper from lower case. Repair a relative path when either end moves.
        decoded = _decoded(ref, markdown)
        base = _base(decoded, before.root) if markdown else style
        touched = old != wanted or at != now_at
        if markdown and base == "relative" and touched:
            exact = posixpath.join(posixpath.dirname(now_at), decoded)
            right = posixpath.normpath(exact) == wanted == new
        else:
            right = new == wanted and _STRENGTH[via] >= _STRENGTH[style]
            right = right and (not markdown or via == base or not touched)
        if right:
            return None
        return after._spelling(Link(ref, markdown, angle=angle), now_at, wanted, base)

    def replacement(link: Link) -> str | None:
        return None if link.code else spelling(link.ref, link.markdown, link.angle)

    parts = split_note(text)
    header = _edit_header(parts.header, replacement)
    changes = []
    for link in body_links(parts.body):
        name = replacement(link)
        if name is not None:
            changes.append((link.start, link.end, name))
    if not changes and header == parts.header:
        return text
    return parts.opening + header + parts.closing + _splice(parts.body, changes)
