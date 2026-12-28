"""Resolve a note's links against the files on either side of a move."""

from __future__ import annotations

import posixpath
import re
import unicodedata
from collections import defaultdict
from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass
from urllib.parse import quote, unquote

import yaml

from shared.runtime.knowledge.note_header import _Loader, split_note, storable_text


@dataclass(frozen=True)
class Named:
    path: str
    id: str
    aliases: tuple[str, ...] = ()


def _fold(value: str) -> str:
    return unicodedata.normalize("NFC", value).casefold()


def _stem(name: str) -> str:
    return name[:-3] if name[-3:].lower() == ".md" else name


def _decoded(ref: str, markdown: bool) -> str:
    return unquote(ref) if markdown else ref


class Names:
    """The files of the knowledge folder and what they are called."""

    def __init__(self, files: Iterable[str], notes: Iterable[Named]):
        self._paths: dict[str, list[str]] = defaultdict(list)
        self._ends: dict[str, list[str]] = defaultdict(list)
        self._files: dict[str, list[str]] = defaultdict(list)
        self._ids: dict[str, list[str]] = defaultdict(list)
        self._aliases: dict[str, set[str]] = defaultdict(set)
        for path in sorted(set(files), key=lambda p: (len(p), _fold(p), p)):
            key = _fold(path)
            self._paths[key].append(path)
            self._files[_stem(posixpath.basename(key))].append(path)
            parts = key.split("/")
            for i in range(1, len(parts) - 1):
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
            # Try an actual path before the shorter spellings. Exact case
            # distinguishes two files Git can hold even on a case-blind client.
            rooted = target.lstrip("/")
            options = []
            if not target.startswith("/"):
                options.append(("relative", posixpath.join(folder, target)))
            if _fold(rooted).startswith("knowledge/"):
                options.append(("repo", rooted))
            options.append(("root", "knowledge/" + rooted))
            for style, path in options:
                path = posixpath.normpath(path)
                choices = [path]
                if not markdown and not path.lower().endswith(".md"):
                    choices.append(path + ".md")
                for choice in choices:
                    found = self._paths.get(_fold(choice))
                    if found:
                        return (choice if choice in found else found[0]), style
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
            candidates = [p for p in files if _fold(p).startswith(local)] or files
            for path in candidates:
                if _stem(posixpath.basename(path)) == name:
                    return path, "name"
            return candidates[0], "name"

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
        root = path.removeprefix("knowledge/")
        if style == "relative":
            name = posixpath.relpath(path, posixpath.dirname(at))
            if (
                original.startswith("./") or (not link.markdown and "/" not in name)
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
        for candidate in (name, root, path, "/" + path):
            if not original.lower().endswith(".md"):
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

    @property
    def slug(self) -> str:
        return _stem(posixpath.basename(_decoded(self.ref, self.markdown)))

    @property
    def key(self) -> str:
        return storable_text(_fold(self.slug))

    @property
    def note(self) -> bool:
        name = _decoded(self.ref, self.markdown)
        return name.lower().endswith(".md") or (
            not self.markdown and not posixpath.splitext(name)[1]
        )


# A failed match must stop at the next possible opener, also inside
# destinations. Angle destinations allow brackets but never another '<'.
_LINK = re.compile(
    r"\[\[(?P<wiki>[^\[\]\r\n]++)\]\]"
    r"|\[[^\[\]]*+\]\([ \t]*+(?:"
    r"<(?P<angle>[^<>\r\n]++)>(?:#[^\s()\[]*+)?"
    r"|(?P<bare>(?:https?://(?:[^/@\s\[\]()]+@)?\[[^\[\]\s()]++\])?"
    r"(?:[^\s()\[]++|\([^()\[]*+\))*+)"
    r'|(?P<loose>[^()\[\r\n"]++)'
    r')(?:[ \t]*+(?<=[ \t])"[^"\r\n]*+")?[ \t]*+\)',
    re.IGNORECASE,
)
_SCHEME = re.compile(r"[a-zA-Z][a-zA-Z0-9+.\-]*:(?!\s)")
_FENCE = re.compile(r"(?:[ \t]*>[ \t]*)*+[ \t]*(`{3,}|~{3,})(.*)")
_BLOCK_START = re.compile(r"[ \t]*(?:[-*+][ \t]|\d{1,9}[.)][ \t]|#{1,6}[ \t]|\|)")
_TICKS = re.compile(r"`+")


def _external(ref: str) -> bool:
    return ref.startswith("//") or bool(_SCHEME.match(ref))


def _inline_code(body: str, start: int, end: int, mask: bytearray) -> None:
    # Pair runs by width once. Trying every opener against all later
    # backticks is quadratic when none has a partner.
    runs = list(_TICKS.finditer(body, start, end))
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
    if "`" not in body and "~~~" not in body:
        return mask
    start = pos = 0
    fence = ""
    for line in body.splitlines(keepends=True):
        end = pos + len(line)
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


def _target(raw: str, start: int, markdown: bool, **options: bool) -> Link | None:
    if not markdown:
        raw = raw.partition("|")[0].rstrip("\\")
    raw = raw.partition("#")[0]
    ref = raw.strip()
    if not ref or _external(ref):
        return None
    start += len(raw) - len(raw.lstrip())
    return Link(ref, markdown, start, start + len(ref), **options)


def body_links(body: str, *, related: bool = False) -> list[Link]:
    """Keep examples in the graph, but mark them for lint and edits."""
    mask = _code(body)
    result = []
    matched = False
    for match in _LINK.finditer(body):
        matched = True
        kind = match.lastgroup
        link = _target(
            match[kind],
            match.start(kind),
            kind != "wiki",
            angle=kind == "angle",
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
    for match in _LINK.finditer(body):
        if match["wiki"] or (match.start() and body[match.start() - 1] == "!"):
            continue
        target = match[match.lastgroup].strip()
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


def _values(header: str) -> Iterator[_Value]:
    if not header:
        return
    try:
        root = yaml.compose(header, Loader=_Loader)
    except (yaml.YAMLError, ValueError, RecursionError):
        return
    if not isinstance(root, yaml.MappingNode):
        return
    seen = set()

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
        yield from visit(value, key.value == "related")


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


def _edit_header(header: str, replacement: Callable[[Link], str | None]) -> str:
    changes = []
    expected = []
    for value in _values(header):
        expected.append(value.text)
        links = body_links(value.text, related=value.related)
        if not links:
            continue
        start = value.start
        raw = header[start : value.end]
        if raw.startswith(("&", "!")):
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
        written = links if raw == value.text else body_links(raw, related=value.related)
        if len(links) != len(written):
            continue
        edits = []
        for link, span in zip(links, written):
            name = replacement(link)
            if name is None or "\n" in raw[span.start : span.end]:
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
            changes.append((start + span.start, start + span.end, encoded))
            edits.append((link.start, link.end, name))
        expected[-1] = _splice(value.text, edits)

    if not changes:
        return header
    changed = _splice(header, changes)
    if [v.text for v in _values(changed)] != expected:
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
    """Only change a spelling that would lose or change its file."""

    def replacement(link: Link) -> str | None:
        if link.code:
            return None
        old, style = before._lookup(link.ref, at, link.markdown)
        if old is None:
            return None
        wanted = moved.get(old, old)
        new, via = after._lookup(link.ref, now_at, link.markdown)
        if wanted == new and not (
            (style not in ("id", "alias") and via == "id")
            or (style in ("relative", "repo", "root") and via == "name")
        ):
            return None
        return after._spelling(link, now_at, wanted, style)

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
