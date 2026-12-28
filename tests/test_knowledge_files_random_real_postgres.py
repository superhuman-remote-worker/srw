"""Model the Git tree, link destinations and a feed reader independently of SRW."""

from __future__ import annotations

import hashlib
import os
import posixpath as path
import random
import re
import unicodedata
from dataclasses import dataclass, replace
from urllib.parse import quote, unquote

import pytest

from tests._kb_api import BASE, HOME, REPO, postgres, stage  # noqa: F401

SEEDS = range(int(os.getenv("KB_FILES_SEEDS", "12")))
STEPS = int(os.getenv("KB_FILES_STEPS", "36"))
FILES = f"{BASE}/files"
FEED = f"{BASE}/changes"
NOTES = f"{BASE}/notes"
ROOT = "knowledge/"
PNG = b"\x89PNG\r\n\x1a\n\xff\0"
PDF = b"%PDF-1.6\n\x80\xff"
MENU = ROOT + "menu.md"
SOUP = ROOT + "recipes/soup.md"
BOWL = ROOT + "recipes/bowl.png"
REPORT = ROOT + "cards/report.pdf"
PRIVATE = "memory/seed"
BAD_VERSION = "f" * 40


def version(data):
    return hashlib.sha1(b"blob %d\0" % len(data) + data).hexdigest()


def note(name, body, header=""):
    return f"---\nid: {name}\n{header}---\n{body}".encode()


def kitchen(files):
    tree = {
        PRIVATE: b"private\n",
        MENU: note(
            "menu",
            "[[soup#Salt|Hot]] [[starter]] [[stock-id]] [[missing]]\n"
            '[Pot](recipes/soup.md#Salt "Hot") [[cards/stock]]\n'
            "`[[soup]]` [Outside](../memory/seed) [[#Rice]]\n"
            "```md\n![[soup]]\n```\n"
            + (
                "![[bowl.png|300]] [[report.pdf]] ![[recipes/bowl.png]]\n"
                "[List](cards/report.pdf#page=3) [List](cards/report.pdf#page=4)\n"
                "![Tray](<pics/Grün (1) 50%.png>) ![[Grün (1) 50%.png]]\n"
                "![Small](pics/rice%20bowl.png) [[rice bowl.png]]\n"
                "[[plate.png]] [Plate](plate.png) ![[gone.jpg]]\n"
                if files
                else ""
            ),
            "title: '[[soup]]'\nrelated: ['[[soup]]']\n"
            + ("cover: '![[bowl.png]]'\n" if files else ""),
        ),
        SOUP: note(
            "soup",
            "# Soup\n\n[[menu]] [Stock](../cards/stock.md)\n"
            + (
                "![Bowl](bowl.png) ![[bowl.png|300]] [Bowl](<bowl.png>)\n"
                "[Report](../cards/report.pdf#page=3) [Home](/knowledge/menu.md)\n"
                "`![Bowl](bowl.png)` ![Bowl](bowl.png)\n"
                if files
                else ""
            ),
            "aliases: [starter]\n",
        ),
        ROOT + "cards/stock.md": note(
            "stock-id",
            "[[soup]] [[menu]]\n" + ("![[BOWL.png]] ![[plate.png]]\n" if files else ""),
        ),
        ROOT + "garden/list.md": note(
            "list",
            "[[soup]] [Soup](<../recipes/soup.md>)\r\n"
            + ("![[bowl.png]] ![[plate.png]]\r\n" if files else ""),
        ),
    }
    if files:
        tree.update(
            {
                BOWL: PNG + b"one",
                ROOT + "garden/Bowl.png": PNG + b"two",
                ROOT + "pics/Grün (1) 50%.png": PNG + b"green",
                ROOT + "pics/rice bowl.png": PNG + b"rice",
                ROOT + "pics/plate.png": PNG + b"plate",
                REPORT: PDF + b"one",
                ROOT + "garden/report.pdf": PDF + b"two",
            }
        )
    return tree


def is_note(p):
    return (
        p.startswith(ROOT)
        and p.endswith(".md")
        and path.basename(p) not in {"index.md", "log.md"}
    )


def split_note(data):
    header, body = data.decode().split("\n---\n", 1)
    return header + "\n---\n", body


def fold(value):
    return unicodedata.normalize("NFC", value.casefold())


@dataclass(frozen=True)
class Link:
    start: int
    ref: str
    markdown: bool
    embed: bool
    angle: bool
    header: bool

    @property
    def prefix(self):
        return next((s for s in ("/", ROOT) if self.ref.startswith(s)), "")

    @property
    def relative_markdown(self):
        return self.markdown and not self.prefix


# A destination span excludes its punctuation, fragment, title and display text.
TOKEN = re.compile(
    r"(?P<code>^```.*?^```|^~~~.*?^~~~|`[^`\n]*`"
    r"|\r?\n[ \t]*\r?\n(?:(?: {4}|\t)[^\n]*(?:\n|$))+)"
    r"|(?P<embed>!)?(?:\[\[(?P<wiki>[^\]\n]+)\]\]"
    r"|\[[^\]\n]*\]\((?:<(?P<angle>[^>\n]+)>|(?P<bare>(?:\\[()]|[^\\\s()]|\([^()\s]*\))+))"
    r"""(?:[ \t]+(?:"[^\n"]*"|'[^\n']*'|\([^\n()]*\)))?\))""",
    re.M | re.S,
)


def links(data):
    header, body = split_note(data)
    for match in TOKEN.finditer(header + body):
        if match["code"]:
            continue
        inside = match.start() < len(header)
        if inside:
            field = header[: match.start()].splitlines()[-1].partition(":")[0]
            if field not in {"related", "cover"}:
                continue
        group = match.lastgroup
        ref = match[group].split("|", 1)[0].split("#", 1)[0]
        if not ref or re.match(r"^(?:[a-zA-Z][\w+.-]*:|//)", ref):
            continue
        yield Link(
            match.start(group),
            ref,
            group != "wiki",
            bool(match["embed"]),
            group == "angle",
            inside,
        )


@dataclass(frozen=True)
class Hit:
    target: str | None
    rule: int = 0
    outside: bool = False


def destination(ref):
    return unquote(re.sub(r"\\([()])", r"\1", ref))


def relative(source, ref):
    return path.normpath(path.join(path.dirname(source), destination(ref)))


class Book:
    def __init__(self, tree):
        self.tree = tree
        self.names = {}
        self.aliases = {}
        self.paths = {}
        self.ids = {}
        for p, data in sorted(tree.items()):
            if not p.startswith(ROOT):
                continue
            self.paths[fold(p)] = p
            leaf = fold(path.basename(p)).removesuffix(".md")
            self.names.setdefault(leaf, []).append(p)
            if is_note(p):
                header, _ = split_note(data)
                self.ids[p] = re.search(r"^id: (.+)$", header, re.M)[1]
                for values in re.findall(r"^aliases: \[(.+)\]", header, re.M):
                    for alias in values.split(","):
                        self.aliases.setdefault(fold(alias.strip()), []).append(p)

    def locate(self, name):
        return next(p for p, s in self.ids.items() if s == name)

    def resolve(self, source, link):
        ref = destination(link.ref)
        plain = link.markdown and not ref.lower().endswith(".md")
        if link.markdown or "/" in ref:
            local = relative(source, link.ref)
            absolute = ref.lstrip("/")
            if ref.startswith("/") or absolute.startswith(ROOT):
                root = path.normpath(absolute)
                if not root.startswith(ROOT):
                    return Hit(None, outside=True)
            elif not local.startswith(ROOT):
                return Hit(None, outside=True)
            candidates = [local, absolute, path.normpath(ROOT + absolute)]
            for candidate in candidates:
                key = fold(candidate)
                if key in self.paths:
                    return Hit(self.paths[key], 4)
                if not link.markdown and key + ".md" in self.paths:
                    return Hit(self.paths[key + ".md"], 4)
            if not link.markdown:
                suffix = "/" + fold(ref).removesuffix(".md")
                choices = [
                    p
                    for k, p in self.paths.items()
                    if k.removesuffix(".md").endswith(suffix)
                ]
                return Hit(choices[0], 4) if len(choices) == 1 else Hit(None)
        name = fold(path.basename(ref)).removesuffix(".md")
        options = self.names.get(name)
        # A Markdown link shows what it leads to: without ".md" it is no note.
        if options and plain:
            options = [p for p in options if not is_note(p)]
        if options:
            folder = path.dirname(source) + "/"

            def rank(p):
                return (not p.startswith(folder), len(p), fold(p))

            return Hit(min(options, key=rank), 3)
        if plain:
            return Hit(None)
        for p, n in self.ids.items():
            if fold(n) == name:
                return Hit(p, 2)
        options = self.aliases.get(name, [])
        return Hit(options[0], 1) if len(options) == 1 else Hit(None)

    def targets(self, source):
        seen = set()
        result = []
        for link in links(self.tree[source]):
            if link.header:
                continue
            key = (link.ref, link.embed, link.markdown)
            hit = self.resolve(source, link)
            if hit.outside or key in seen:
                continue
            seen.add(key)
            p = hit.target
            result.append(
                dict(
                    ref=link.ref,
                    embed=link.embed,
                    markdown=link.markdown,
                    kind=("note" if p in self.ids else "file") if p else None,
                    path=p,
                    id=self.ids.get(p),
                    version=version(self.tree[p]) if p else None,
                    size=len(self.tree[p]) if p else None,
                )
            )
        return result

    def spelling(self, source, link, target):
        """One valid spelling for the model's own walks without HTTP."""
        ref = link.ref
        if ref.startswith("/"):
            value = "/" + target
        elif ref.startswith("knowledge/"):
            value = target
        elif link.markdown or ref.startswith(("./", "../")):
            value = path.relpath(target, path.dirname(source))
            if ref.startswith("./") and not value.startswith("../"):
                value = "./" + value
        elif "/" in ref:
            value = target.removeprefix(ROOT)
            if "/" not in value:
                value = target
        else:
            value = path.basename(target)
            trial = replace(link, ref=value)
            if self.resolve(source, trial).target != target:
                value = target.removeprefix(ROOT)
        if not ref.lower().endswith(".md"):
            value = value.removesuffix(".md")
        if (link.markdown and not link.angle) or re.search("%[0-9a-fA-F]{2}", ref):
            value = quote(value)
        return value


@dataclass
class Step:
    label: str
    ops: list[dict]
    route: str = "batch"
    error: tuple[int, str] | None = None


def put(p, data, **guards):
    return dict(op="put_file", path=p, text=data, **guards)


def move(p, dest, **fields):
    return dict(op="move_file", path=p, to=dest, **fields)


def update(name, **changes):
    return dict(op="update", id=name, **changes)


def remove(p, **guards):
    return dict(op="delete_file", path=p, **guards)


def as_bytes(value):
    return value if isinstance(value, bytes) else value.encode()


@dataclass(frozen=True)
class Repair:
    index: int
    original: Link
    target: str
    rule: int

    def check(self, book, source, link):
        old = self.original
        context = f"{source} link {self.index} {old.ref!r} -> {link.ref!r}"
        diff(
            (old.markdown, old.angle, old.embed, old.header),
            (link.markdown, link.angle, link.embed, link.header),
            context + " form",
        )
        if old.markdown or old.prefix:
            diff(old.prefix, link.prefix, context + " prefix")
        if is_note(self.target):
            diff(
                old.ref.lower().endswith(".md"),
                link.ref.lower().endswith(".md"),
                context + " suffix",
            )
        hit = book.resolve(source, link)
        diff(self.target, hit.target, context + " target")
        if hit.rule < self.rule:
            rules = ("unresolved", "alias", "ID", "file name", "path")
            pytest.fail(
                f"{context} weaker rule {rules[self.rule]} -> {rules[hit.rule]}"
            )
        if old.relative_markdown:
            diff(self.target, relative(source, link.ref), context + " relative path")


def substitute(data, edits):
    text = data.decode()
    for link, ref in reversed(edits):
        text = text[: link.start] + ref + text[link.start + len(link.ref) :]
    return text.encode()


@dataclass
class Item:
    """Keep the original blob attached to an object as its path changes."""

    original: str | None
    path: str
    note_id: str | None
    deleted: bool = False

    def previous_version(self, before):
        return version(before.tree[self.original]) if self.original else None


@dataclass
class Result:
    item: Item
    moved_from: str | None
    same_path: bool

    def fields(self, before, after):
        item = self.item
        data = None if item.deleted else after.tree[item.path]
        fields = {
            "path": item.path,
            "previous_version": item.previous_version(before),
            "version": version(data) if data is not None else None,
            "moved_from": self.moved_from,
        }
        if item.note_id is None:
            fields["size"] = len(data) if data is not None else None
        if self.same_path:
            fields["already_applied"] = True
        return fields


def refusal(book, items, p, dest, op):
    guard = op.get("version")
    if guard and guard != "*":
        if p not in items or guard != items[p].previous_version(book):
            return 412, "version_changed"
    if dest and is_note(dest) != is_note(p):
        return 422, "invalid_path"
    if dest or op["op"] == "put_file":
        key = fold(dest or p)
        if any(q != p and fold(q) == key for q in items):
            return 409, "path_exists"
    return None


class Transition:
    """Map old paths to final paths, even when a batch reuses a temporary name."""

    def __init__(self, book, step):
        self.before = book
        self.enabled = set()
        self.results = []
        self.error = None
        self.repairs = {}
        items = {p: Item(p, p, book.ids.get(p)) for p in book.tree}
        draft = book.tree.copy()
        for index, op in enumerate(step.ops):
            kind = op["op"]
            p = (
                next(p for p, it in items.items() if it.note_id == op["id"])
                if "id" in op
                else op["path"]
            )
            dest = op.get("path") if kind == "update" else op.get("to")
            item = items.get(p)
            if step.route != "push":
                if error := refusal(book, items, p, dest, op):
                    self.error = (index, *error)
                    break
            if kind == "put_file":
                draft[p] = as_bytes(op["text"])
                if item is None:
                    items[p] = item = Item(None, p, Book({p: draft[p]}).ids.get(p))
            elif kind in ("delete", "delete_file"):
                del draft[p]
                items.pop(p).deleted = True
            else:
                if "body" in op:
                    draft[p] = (split_note(draft[p])[0] + op["body"]).encode()
                if dest and dest != p:
                    assert dest not in draft, dest
                    draft[dest] = draft.pop(p)
                    items[dest] = items.pop(p)
                    item.path = dest
                    if (
                        item.original
                        and step.route != "push"
                        and op.get("update_links", True)
                    ):
                        self.enabled.add(item.original)
            self.results.append(
                Result(item, p if dest and dest != p else None, dest == p)
            )
        assert (self.error[1:] if self.error else None) == step.error, (
            step.label,
            self.error,
        )
        if self.error:
            self.draft = book
            self.results.clear()
            return
        self.dest = {item.original: p for p, item in items.items() if item.original}
        self.enabled = {p for p in self.enabled if p in self.dest and p != self.dest[p]}
        self.draft = Book(draft)
        moved_to = {self.dest[p] for p in self.enabled}
        disabled = {p for p, q in self.dest.items() if p != q and p not in self.enabled}
        for old in sorted(book.ids.keys() & self.dest.keys()):
            new = self.dest[old]
            for number, link in enumerate(links(draft[new])):
                hit = book.resolve(old, link)
                if hit.target not in self.dest:
                    continue
                target = self.dest[hit.target]
                current = self.draft.resolve(new, link)
                endpoint_moved = old in self.enabled or hit.target in self.enabled
                captured = current.target in moved_to and current.target != target
                # External and disabled moves can leave stale links by design.
                if not (endpoint_moved or captured) and (
                    old in disabled or hit.target in disabled
                ):
                    continue
                if not self.enabled:
                    diff(target, current.target, f"{new} {link.ref} target")
                    continue
                if link.relative_markdown:
                    was_exact = relative(old, link.ref) == hit.target
                    needs_repair = (endpoint_moved or was_exact) and relative(
                        new, link.ref
                    ) != target
                else:
                    needs_repair = current.rule < hit.rule
                if current.target != target or needs_repair:
                    self.repairs.setdefault(new, []).append(
                        Repair(number, link, target, hit.rule)
                    )

    def example(self):
        result = self.draft.tree.copy()
        for source, repairs in self.repairs.items():
            edits = [
                (r.original, self.draft.spelling(source, r.original, r.target))
                for r in repairs
            ]
            result[source] = substitute(result[source], edits)
        return result

    def verify(self, actual):
        """Only required destinations can vary. Carry their validated bytes forward."""
        expected = self.draft.tree.copy()
        diff(sorted(expected), sorted(actual), "paths")
        for source in self.draft.ids:
            repairs = {r.index: r for r in self.repairs.get(source, ())}
            if not repairs and actual[source] == expected[source]:
                continue
            original = list(links(expected[source]))
            received = list(links(actual[source]))
            diff(len(original), len(received), f"{source} link count")
            edits = []
            for index, link in enumerate(received):
                if index not in repairs:
                    diff(
                        original[index].ref,
                        link.ref,
                        f"{source} link {index} must stay unchanged",
                    )
                    continue
                repair = repairs[index]
                repair.check(self.draft, source, link)
                edits.append((repair.original, link.ref))
            expected[source] = substitute(expected[source], edits)
        diff(expected, actual, "tree")
        return Book(expected)


def steps(rng, files, current):
    """Shuffle small scenarios. Their operands come from the current model."""
    n = 0
    while True:
        deck = [
            "move note",
            "edit note",
            "swap notes",
            "stale note",
            "push note",
            "note lifetime",
            "taken note",
        ]
        if files:
            deck += [
                "swap files",
                "chain",
                "rename",
                "mixed",
                "push file",
                "push linked",
                "binary",
                "batch text",
                "wrong kind",
                "stale file",
                "wrong batch",
                "disabled",
                "case",
                "delete file",
                "stale batch",
            ]
        rng.shuffle(deck)
        for action in deck:
            n += 1
            folder = rng.choice(["recipes", "garden", "cards", "pics"])
            base = f"{ROOT}{folder}/"
            label = f"{action} {n}"
            name = rng.choice(["soup", "stock-id", "list"])
            fresh = f"{base}dish {n}.md"
            extra = f"{base}Süß (1) {n}%.pdf"
            temp = f"{base}temp{n}"
            data = rng.choice((PNG, PDF)) + rng.randbytes(12)
            if action in ("push file", "push note", "note lifetime", "binary"):
                is_file = action in ("push file", "binary")
                p = extra if is_file else f"{base}sprout{n}.md"
                dest = f"{ROOT}cards/fresh{n}" + (".pdf" if is_file else ".md")
                first = data if is_file else note(f"sprout{n}", "[[soup]]\n")
                second = first + (rng.randbytes(4) if is_file else b"[[menu]]\n")
                route = "push" if action.startswith("push") else "single"
                yield Step(label + " add", [put(p, first)], route)
                yield Step(
                    label + " replace", [put(p, second, version=version(first))], route
                )
                if route == "push" or is_file:
                    yield Step(label + " move", [move(p, dest)], route)
                    p = dest
                yield Step(
                    label + " delete", [remove(p, version=version(second))], route
                )
                continue

            def choose(book):
                p = book.locate(name)
                other = book.locate("menu")
                guard = version(book.tree[p])
                if action == "move note":
                    if files and rng.choice([True, False]):
                        return Step(label, [move(p, fresh, version=guard)], "single")
                    return Step(
                        label, [update(name, path=fresh, version=guard)], "single"
                    )
                if action == "edit note":
                    body = split_note(book.tree[p])[1] + f"Season {n}. [[menu]]\n"
                    return Step(label, [update(name, body=body, version=guard)])
                if action == "swap notes":
                    return Step(
                        label,
                        [
                            update(name, path=temp + ".md"),
                            update("menu", path=p),
                            update(name, path=other),
                        ],
                    )
                if action == "stale note":
                    return Step(
                        label,
                        [remove(p, version=BAD_VERSION)],
                        "single",
                        (412, "version_changed"),
                    )
                if action == "taken note":
                    return Step(
                        label,
                        [update(name, path=other)],
                        "single",
                        (409, "path_exists"),
                    )
                pictures = [
                    q
                    for q in sorted(book.tree)
                    if q.startswith(ROOT) and not is_note(q)
                ]
                a, b = rng.sample(pictures, 2)
                suffix = path.splitext(a)[1]
                target = base + f"Dish {n}" + suffix
                if action == "push linked":
                    source = book.locate("menu")
                    return Step(
                        label,
                        [
                            put(a, data),
                            put(
                                source,
                                book.tree[source]
                                + f"\n![[{path.basename(a)}]]\n".encode(),
                            ),
                        ],
                        "push",
                    )
                if action == "rename":
                    return Step(
                        label,
                        [move(a, target, version=version(book.tree[a]))],
                        "single",
                    )
                if action == "case":
                    return Step(
                        label,
                        [
                            move(
                                a,
                                path.join(path.dirname(a), path.basename(a).swapcase()),
                            )
                        ],
                        "single",
                    )
                if action == "disabled":
                    return Step(label, [move(a, target, update_links=False)], "single")
                if action == "swap files":
                    return Step(label, [move(a, temp), move(b, a), move(temp, b)])
                if action == "chain":
                    return Step(label, [move(b, target), move(a, b)])
                if action == "mixed":
                    source = book.locate("soup")
                    picture = next(
                        (
                            book.resolve(source, link).target
                            for link in links(book.tree[source])
                            if link.embed
                            and book.resolve(source, link).target in pictures
                        ),
                        a,
                    )
                    return Step(
                        label,
                        [
                            move(picture, target),
                            move(source, fresh, update_links=rng.choice([True, False])),
                        ],
                    )
                if action == "stale file":
                    op = rng.choice([remove(a), move(a, target), put(a, data)])
                    return Step(
                        label,
                        [dict(op, version=BAD_VERSION)],
                        "single",
                        (412, "version_changed"),
                    )
                if action == "wrong batch":
                    return Step(
                        label,
                        [put(extra, "peas"), move(a, b)],
                        error=(409, "path_exists"),
                    )
                if action == "stale batch":
                    return Step(
                        label,
                        [update(name, path=fresh), remove(a, version=BAD_VERSION)],
                        error=(412, "version_changed"),
                    )
                if action == "wrong kind":
                    return Step(
                        label,
                        [rng.choice([move(a, fresh), move(p, extra)])],
                        "single",
                        (422, "invalid_path"),
                    )
                if action == "delete file":
                    return Step(
                        label, [remove(a, version=version(book.tree[a]))], "single"
                    )
                assert action == "batch text"
                return Step(
                    label,
                    [
                        put(extra, "Brühe"),
                        put(temp + ".md", note(f"rice{n}", "[[menu]]\n").decode()),
                        put(a, "new text", version=version(book.tree[a])),
                    ],
                )

            yield choose(current())
            if action == "batch text":
                yield Step(
                    label + " remove",
                    [remove(extra), {"op": "delete", "id": f"rice{n}"}],
                )
            if action == "delete file":
                yield Step(label + " add", [put(extra, data)], "single")


def slots(rng, suffix):
    names = rng.sample(["pot", "plate", "cup", "tray"], 4)
    return [ROOT + "tools/" + name + suffix for name in names]


def reused_paths(seed, rng, *, stale=False):
    """The last operation guards the occupant, even at a recycled path."""
    notes = seed % 2 == 1
    a, b, c, d = slots(rng, ".md" if notes else ".png")
    first = note("broth", "Soup\n") if notes else PNG + b"a"
    second = note("toast", "Bread\n") if notes else PNG + b"b"
    tree = {
        a: first,
        b: second,
        MENU: note("menu", f"[Soup]({a.removeprefix(ROOT)})\n"),
    }
    prefix = [rng.choice([move(a, c), remove(a)]), move(b, a)]
    action = (seed // 2) % 3
    last = [
        remove(a),
        put(a, note("toast", "More\n").decode() if notes else "More"),
        move(a, d),
    ][action]
    error = None
    if stale:
        label = "stale"
        last["version"] = version(first)
        error = (412, "version_changed")
    elif seed // 6 % 2 == 0:
        label = "current"
        last["version"] = version(second)
    else:
        label = "by path"
        if last["op"] == "put_file":
            last["version"] = "*"
    actions = [Step(f"{label} {last['op']}", [*prefix, last], error=error)]
    if not stale and last["op"] == "move_file":
        actions.append(Step("delete at a new path", [move(d, b), remove(b)]))
    return tree, actions


def stale_guards(seed, rng):
    return reused_paths(seed, rng, stale=True)


def crowded_batch(seed, rng):
    """Many writes share four paths. Pick guards from the pre-batch blobs."""
    notes = seed % 2 == 1
    a, b, c, d = slots(rng, ".md" if notes else ".canvas")
    tree = {
        a: note("broth", "Soup\n") if notes else b"first",
        d: note("toast", "Toast\n") if notes else b"second",
        MENU: note(
            "menu", f"[A]({a.removeprefix(ROOT)}) [D]({d.removeprefix(ROOT)})\n"
        ),
    }
    chain = [move(a, b), move(b, b), move(b, c)]
    paths = {c: a, d: d}
    ids = Book(tree).ids
    batch = []
    count = rng.randint(8, 12)
    for i in range(count):
        src = rng.choice(sorted(paths))
        origin = paths[src]
        guard = version(tree[origin])
        choice = rng.randrange(5)
        if i == count - 1 and choice == 2:
            batch.append(remove(src, version=guard))
        elif choice == 0:
            batch.append(move(src, src, version=guard))
        elif choice == 1:
            text = f"Batch {i}\n"
            if notes:
                text = note(ids[origin], text).decode()
            batch.append(put(src, text, version=guard))
        else:
            dst = rng.choice(sorted({a, b, c, d} - paths.keys()))
            if notes and choice == 2:
                batch.append(update(ids[origin], path=dst, version=guard))
            else:
                batch.append(move(src, dst, version=guard))
            paths[dst] = paths.pop(src)
    return tree, [
        Step("same path", [move(a, a), move(d, d)]),
        Step("chain", chain),
        Step("crowded batch", batch),
    ]


def equivalent_paths(seed, rng):
    """Check equivalence against the paths still occupied at each operation."""
    suffix = ".md" if seed % 2 else ".png"
    taken = ROOT + "Grün" + suffix
    variant = ROOT + ("gRÜN" if seed % 4 < 2 else "Gru\u0308n") + suffix
    other, spare, third, fresh = slots(rng, suffix)
    tree = {
        taken: note("leaf", "Leaf") if is_note(taken) else b"leaf",
        other: note("cup", "Cup") if is_note(other) else b"cup",
        third: note("pot", "Pot") if is_note(third) else b"pot",
    }
    free = remove(taken) if seed % 8 < 4 else move(taken, spare)
    take = rng.choice(
        [
            move(other, variant),
            put(variant, note("tea", "Tea").decode() if is_note(variant) else "Tea"),
        ]
    )
    route = "single" if seed // 8 % 2 == 0 else "batch"
    ops = []
    target = taken
    if route == "batch" and seed // 16 % 2:
        folder = fresh.removesuffix(suffix) + "/"
        ops.append(move(variant, folder + path.basename(variant)))
        target = folder + path.basename(taken)
    if seed // 4 % 2 == 0:
        ops.append(move(third, target))
    else:
        ops.append(
            put(target, note("pear", "Pear").decode() if is_note(target) else "Pear")
        )
    return tree, [
        Step("rename self", [move(taken, variant)], "single"),
        Step("restore spelling", [move(variant, taken)]),
        Step("freed name", [free, take]),
        Step(f"occupied {route} {ops[-1]['op']}", ops, route, (409, "path_exists")),
    ]


LINK_CASES = (
    "index-nul",
    "index-gif",
    "log-nul",
    "log-gif",
    "upper-nul",
    "upper-gif",
    "header",
    "escape",
    "single-title",
    "paren-title",
    "indented",
)


def link_cases(seed, rng):
    kind = LINK_CASES[seed % len(LINK_CASES)]
    src = ROOT + ("bowl(new).png" if kind == "escape" else "bowl.png")
    text = "Soup\n"
    header = ""
    tree = {src: PNG}
    if kind == "header":
        header = (
            "padding: "
            + ("x" * 66000)
            + "\ntitle: '[[bowl.png]]'\ncover: '![[bowl.png]]'\n"
        )
        text = "[Plate](bowl.png)\n"
    elif kind == "escape":
        text = r"![a](bowl\(new\).png)" + "\n"
    elif kind == "single-title":
        text = "![a](bowl.png 'Soup')\n"
    elif kind == "paren-title":
        text = "![a](bowl.png (Soup))\n"
    elif kind == "indented":
        text = "Soup\n\n    ![a](bowl.png)\n    ![[bowl.png]]\n\n[Plate](bowl.png)\n"
    else:
        name, marker = kind.split("-")
        filename = {"index": "index.md", "log": "log.md", "upper": "X.MD"}[name]
        prefix = b"GIF89a" if marker == "gif" else b"raw\0"
        tree[ROOT + filename] = prefix + b"\n![[bowl.png]] [Bowl](bowl.png)\n"
        text = "![a](bowl.png)\n"
    dest = rng.choice([ROOT + "tray.png", ROOT + "pics/hot bowl.png"])
    ops = [move(src, dest)]
    route = rng.choice(["batch", "single"])
    if (
        kind in {"escape", "single-title", "paren-title", "indented"}
        and seed // len(LINK_CASES) % 2
    ):
        ops.insert(
            0, update("menu", body=text, version=version(note("menu", "Soup\n")))
        )
        route = "batch"
        text = "Soup\n"
    tree[MENU] = note("menu", text, header)
    return tree, [
        Step(kind, ops, route),
        Step(kind + " return", [move(dest, src)]),
    ]


def diff(expected, actual, context):
    if expected == actual:
        return
    if isinstance(expected, dict) and isinstance(actual, dict):
        for key in sorted(expected.keys() | actual.keys()):
            if key not in actual:
                pytest.fail(f"{context}: missing {key}")
            if key not in expected:
                pytest.fail(f"{context}: unexpected {key}")
            diff(expected[key], actual[key], f"{context} {key}")
    if isinstance(expected, (bytes, list)) and type(expected) is type(actual):
        index = next(
            (i for i, (a, b) in enumerate(zip(expected, actual)) if a != b),
            min(len(expected), len(actual)),
        )
        if isinstance(expected, list):
            if index == min(len(expected), len(actual)):
                pytest.fail(
                    f"{context}: expected {len(expected)} entries, got {len(actual)}"
                )
            diff(expected[index], actual[index], f"{context}[{index}]")
        else:
            area = slice(max(index - 15, 0), index + 35)
            pytest.fail(
                f"{context} byte {index}: expected {expected[area]!r}, got {actual[area]!r}"
            )
    pytest.fail(f"{context}: expected {expected!r}, got {actual!r}")


async def write(api, token, method, url, status, **kwargs):
    headers = {"Authorization": "Bearer " + token, **kwargs.pop("headers", {})}
    response = await api.http.request(
        method, "/api/knowledge" + url, headers=headers, **kwargs
    )
    if response.status_code != status:
        message = f"{method} {url}: expected {status}, got {response.status_code}"
        if response.is_error:
            message += " " + response.text[:240]
        pytest.fail(message)
    return response.json()


async def execute(api, token, transition, step):
    before = transition.before.tree
    after = transition.draft.tree
    if step.route == "push":
        changes = {
            p: after.get(p)
            for p in before.keys() | after.keys()
            if before.get(p) != after.get(p)
        }
        api.forge.push(
            REPO,
            {
                p: v.decode() if is_note(p) and v is not None else v
                for p, v in changes.items()
            },
        )
        return
    if step.route == "batch":
        result = await write(
            api,
            token,
            "POST",
            FEED,
            422 if step.error else 200,
            json={"operations": step.ops},
        )
        if step.error:
            detail = result["detail"]
            assert detail["code"] == "operations_refused"
            (error,) = detail["errors"]
            assert (error["index"], error["status"], error["code"]) == transition.error
            return
        return result
    (op,) = step.ops
    status = step.error[0] if step.error else 200
    kind = op["op"]
    if kind == "update":
        body = {k: v for k, v in op.items() if k not in ("op", "id")}
        answer = await write(
            api, token, "PATCH", f"{NOTES}/{op['id']}", status, json=body
        )
    else:
        p = op["path"]
        guard = {"If-Match": f'"{op["version"]}"'} if "version" in op else {}
        method = {"move_file": "PATCH", "put_file": "PUT", "delete_file": "DELETE"}[
            kind
        ]
        kw = {}
        if method == "PUT":
            kw["content"] = as_bytes(op["text"])
            if not guard:
                guard = {"If-None-Match": "*"}
        if method == "PATCH":
            kw["json"] = {k: v for k, v in op.items() if k in ("to", "update_links")}
        answer = await write(
            api, token, method, f"{FILES}/{quote(p)}", status, headers=guard, **kw
        )
    if step.error:
        assert answer["detail"]["code"] == step.error[1], answer["detail"]
        return
    return answer


async def check_results(api, token, transition, step, after, answer, history):
    repo = api.forge.repos[REPO]
    changed = transition.before.tree != after.tree
    diff(repo.commits[-1].sha if changed else None, answer["commit"], "commit")
    batch = step.route == "batch"
    rows = answer["results"] if batch else [answer]
    diff(len(step.ops), len(rows), "results")
    checked = set()
    for i, (op, expected, row) in enumerate(
        zip(step.ops, transition.results, rows, strict=True)
    ):
        item = expected.item
        fields = expected.fields(transition.before, after)
        if batch:
            fields.update(op=op["op"], id=item.note_id)
        elif item.note_id is not None:
            fields["id"] = item.note_id
            if item.deleted:
                fields["deleted"] = True
                assert row.get("version") is None
                fields.pop("version")
        else:
            assert "previous_commit" in row
        label = f"result {i} {op['op']} at {item.path}"
        diff(fields, {k: row[k] for k in fields if k in row}, label)
        if item.original is None:
            diff(None, row.get("previous_commit"), label + " previous_commit")
            continue
        # Notes and batch rows can omit the undo commit. Their baseline is the old head.
        commit = row.get("previous_commit", history[-1])
        assert commit in history, (label, "previous_commit", commit)
        key = (item.original, commit)
        if key in checked:
            continue
        checked.add(key)
        old = await api.http.get(
            f"/api/knowledge{FILES}/{quote(item.original)}",
            params={"commit": commit},
            headers={"Authorization": "Bearer " + token},
        )
        assert old.status_code == 200, (label, old.content[:150])
        diff(
            transition.before.tree[item.original],
            old.content,
            f"{label} undo {item.original}",
        )


class Reader:
    def __init__(self):
        self.cursor = None
        self.copy = {}

    async def check(self, api, token, book, files):
        expected = {
            p: version(data) for p, data in book.tree.items() if p.startswith(ROOT)
        }
        listed = (await api.get(FILES, token))["files"]
        diff(expected, {row["path"]: row["version"] for row in listed}, "list")
        for _ in range(len(expected) + 5):
            query = {"since": self.cursor} if self.cursor else {}
            page = await api.get(FEED, token, limit=3, **query)
            for entry in page["changes"]:
                p = entry["path"]
                if entry["change"] == "deleted":
                    self.copy.pop(p)
                else:
                    assert entry["change"] == "changed", entry
                    if old := entry["moved_from"]:
                        self.copy.pop(old)
                    self.copy[p] = entry["version"]
            self.cursor = page["cursor"]
            if not page["more"]:
                break
        else:
            pytest.fail("feed did not end")
        diff(expected, self.copy, "feed")
        assert (await api.sweep())["errors"] == 0
        for p, name in sorted(book.ids.items()):
            params = {"include": "targets"} if files else {}
            row = await api.get(f"{NOTES}/{name}", token, **params)
            diff(p, row["path"], name)
            diff(expected[p], row["version"], p)
            if files:
                diff(book.targets(p), row["targets"], f"targets {p}")
        if files:
            diff(
                {p: len(book.tree[p]) for p in expected},
                {r["path"]: r["size"] for r in listed},
                "sizes",
            )


async def walk(api, seed, files=True, count=STEPS, scenario=None):
    rng = random.Random(seed)
    repo = api.forge.repos[REPO]
    owner = next(
        user
        for (kb, user), role in api.people.roles.items()
        if kb == HOME and role == "owner"
    )
    token = api.people.token(owner, f"knowledge:write:{HOME}")
    reader = Reader()
    if scenario:
        tree, actions = scenario(seed, rng)
        book = Book({PRIVATE: b"private\n", **tree})
    else:
        book = Book(kitchen(files))
        actions = steps(rng, files, lambda: book)
    number = 0
    setup = f" ({actions[0].label})" if scenario else ""
    label = "initial" + setup
    try:
        notes = {p: data for p, data in book.tree.items() if is_note(p) or p == PRIVATE}
        api.forge.push(
            REPO,
            dict.fromkeys(repo.files) | {p: data.decode() for p, data in notes.items()},
        )
        await reader.check(api, token, Book(notes), files)
        if files:
            label = "push pictures and reports" + setup
            api.forge.push(
                REPO, {p: data for p, data in book.tree.items() if p not in notes}
            )
            diff(book.tree, {p: api.forge.raw(REPO, p) for p in repo.files}, "tree")
            await reader.check(api, token, book, files)
        for number, step in enumerate(actions, 1):
            if number > count:
                break
            label = step.label
            transition = Transition(book, step)
            history = [commit.sha for commit in repo.commits]
            answer = await execute(api, token, transition, step)
            actual = {
                p: api.forge.raw(REPO, p) if files else as_bytes(data)
                for p, data in repo.files.items()
            }
            after = transition.verify(actual)
            diff(
                int(after.tree != book.tree),
                len(repo.commits) - len(history),
                "commit count",
            )
            if answer is not None:
                await check_results(
                    api, token, transition, step, after, answer, history
                )
            book = after
            await reader.check(api, token, book, files)
    except BaseException as exc:
        exc.add_note(f"seed {seed}, step {number}: {label}")
        raise


@pytest.mark.asyncio
async def test_note_walk(api):
    await walk(api, 0, False, 16)


@pytest.mark.asyncio
@pytest.mark.parametrize("seed", SEEDS, ids=lambda n: f"seed-{n}")
async def test_files_walk(api, seed):
    await walk(api, seed, True, STEPS)


INTERACTIONS = (reused_paths, stale_guards, crowded_batch, equivalent_paths, link_cases)


@pytest.mark.asyncio
@pytest.mark.parametrize("scenario", INTERACTIONS, ids=lambda f: f.__name__)
@pytest.mark.parametrize("seed", SEEDS, ids=lambda n: f"seed-{n}")
async def test_file_interactions(api, seed, scenario):
    await walk(api, seed, scenario=scenario)


def test_model():
    book = Book(kitchen(True))
    targets = book.targets(MENU)
    assert [row["ref"] for row in targets[:5]] == [
        "soup",
        "starter",
        "stock-id",
        "missing",
        "recipes/soup.md",
    ]
    assert [row["id"] for row in targets[:4]] == ["soup", "soup", "stock-id", None]
    assert [row["path"] for row in targets if row["ref"] == "plate.png"] == [
        ROOT + "pics/plate.png",
        ROOT + "pics/plate.png",
    ]
    assert [row["ref"] for row in targets].count("cards/report.pdf") == 1
    assert next(t for t in book.targets(SOUP) if t["ref"] == "bowl.png")["path"] == BOWL
    assert (
        next(
            t for t in book.targets(ROOT + "garden/list.md") if t["ref"] == "bowl.png"
        )["path"]
        == ROOT + "garden/Bowl.png"
    )
    moved = Transition(book, Step("move", [move(BOWL, ROOT + "pics/hot bowl.png")]))
    result = moved.verify(moved.example())
    assert b"![Bowl](../pics/hot%20bowl.png) ![[hot bowl.png|300]]" in result.tree[SOUP]
    assert b"`![Bowl](bowl.png)`" in result.tree[SOUP]


def test_model_markdown_file_fallback():
    tree = {
        SOUP: note("soup", "[png](lost/bowl.png) [note](lost/bowl) [id](soup)"),
        ROOT + "cards/bowl.md": note("bowl", ""),
        ROOT + "pics/bowl.png": PNG,
    }
    book = Book(tree)
    assert [book.resolve(SOUP, link) for link in links(tree[SOUP])] == [
        Hit(ROOT + "pics/bowl.png", 3),
        Hit(None),
        Hit(None),
    ]


def test_model_batch_versions_follow_the_object():
    a, b, c = [ROOT + name for name in ("bowl.md", "cup.md", "pot.md")]
    first, second = note("bowl", "Soup"), note("cup", "Tea")
    book = Book({a: first, b: second})
    prefix = [move(a, c), move(c, c), move(b, a)]
    bad = Step(
        "old guard",
        [*prefix, remove(a, version=version(first))],
        error=(412, "version_changed"),
    )
    refused = Transition(book, bad)
    assert refused.error == (3, 412, "version_changed")
    assert refused.verify(book.tree).tree == book.tree

    text = note("cup", "Water")
    last = put(a, text.decode(), version=version(second))
    change = Transition(book, Step("replace", [*prefix, last]))
    after = change.verify({c: first, a: text})
    rows = [r.fields(book, after) for r in change.results]
    assert [r["moved_from"] for r in rows] == [a, None, b, None]
    assert rows[1]["already_applied"]
    assert [r["previous_version"] for r in rows] == [version(first)] * 2 + [
        version(second)
    ] * 2
    assert [r["version"] for r in rows] == [version(first)] * 2 + [version(text)] * 2


def test_model_markdown_escapes_titles_and_code():
    body = (
        r"![a](bowl\(new\).png 'Soup')"
        "\n[Plate](bowl.png (Tea))\n\n    ![b](bowl.png)\n"
    )
    pic = ROOT + "bowl(new).png"
    plain = ROOT + "bowl.png"
    book = Book({MENU: note("menu", body), pic: PNG, plain: PNG})
    assert [(t["ref"], t["path"]) for t in book.targets(MENU)] == [
        (r"bowl\(new\).png", pic),
        ("bowl.png", plain),
    ]
    step = Step("rename", [move(pic, ROOT + "tray.png"), move(plain, ROOT + "cup.png")])
    change = Transition(book, step)
    expected = "![a](tray.png 'Soup')\n[Plate](cup.png (Tea))\n\n    ![b](bowl.png)\n"
    change.verify({**change.draft.tree, MENU: note("menu", expected)})
    for wrong in (expected.replace("Soup", "Tea"), expected.replace("bowl", "cup")):
        with pytest.raises(pytest.fail.Exception):
            change.verify({**change.draft.tree, MENU: note("menu", wrong)})


@pytest.mark.parametrize(
    "ref", ["Grün 50%.png", "./Gr%C3%BCn 50%25.png"], ids=["literal", "encoded"]
)
def test_model_checks_only_required_destinations(ref):
    original = '![Pot](<bowl.png#top> "Hot") ![[bowl.png|300]]\r\n`[[bowl.png]]`\n'
    tree = {
        SOUP: note("soup", original),
        BOWL: PNG,
        ROOT + "pics/Grün 50%.png": b"other",
    }
    to = ROOT + "recipes/Grün 50%.png"
    change = Transition(Book(tree), Step("move", [move(BOWL, to)]))
    body = original.replace("<bowl.png", "<" + ref).replace(
        "bowl.png|", "recipes/Grün 50%.png|"
    )
    observed = {**change.draft.tree, SOUP: note("soup", body)}
    assert change.verify(observed).tree == observed
    for old, new in (
        ("Pot", "Dish"),
        ("#top", "#salt"),
        ("Hot", "Cold"),
        ("|300", "|200"),
        ("![Pot]", "[Pot]"),
        ("![[", "[["),
        ("\r\n", "\n"),
        ("`[[bowl.png]]`", "`[[new]]`"),
        ("recipes/", "pics/"),
        ("<" + ref + "#top>", "Gr%C3%BCn%2050%25.png#top"),
        (ref, "../wrong/Grün 50%.png"),
        (ref, "../recipes/grün 50%.png"),
        (ref, "knowledge/recipes/Grün 50%.png"),
    ):
        with pytest.raises(pytest.fail.Exception):
            change.verify({**observed, SOUP: note("soup", body.replace(old, new))})


def test_model_rejects_weaker_rules_and_other_forms():
    tree = {MENU: note("menu", "[[recipes/soup|Soup]]"), SOUP: note("soup", "# Soup")}
    change = Transition(Book(tree), Step("move", [move(SOUP, ROOT + "cards/pot.md")]))
    change.verify({**change.draft.tree, MENU: note("menu", "[[cards/pot|Soup]]")})
    for wrong in ("[[pot|Soup]]", "[[soup|Soup]]", "[Soup](cards/pot.md)"):
        with pytest.raises(pytest.fail.Exception):
            change.verify({**change.draft.tree, MENU: note("menu", wrong)})


def test_model_case_change_and_existing_fallback():
    body = "![Pot](bowl.png) [[bowl.png]] [Other](lost/bowl.png)"
    change = Transition(
        Book({SOUP: note("soup", body), BOWL: PNG}),
        Step("case", [move(BOWL, ROOT + "recipes/Bowl.png")]),
    )
    correct = "![Pot](Bowl.png) [[bowl.png]] [Other](Bowl.png)"
    change.verify({**change.draft.tree, SOUP: note("soup", correct)})
    for wrong in (
        body,
        correct.replace("[[bowl", "[[Bowl"),
        correct.replace("[Other](Bowl.png)", "[Other](lost/bowl.png)"),
    ):
        with pytest.raises(pytest.fail.Exception):
            change.verify({**change.draft.tree, SOUP: note("soup", wrong)})


def test_model_moving_source_repairs_relative_fallbacks():
    source, dest = ROOT + "old/menu.md", ROOT + "new/menu.md"
    body = "[Bowl](bowl.png) [Recipe](soup.md) [List](cards/report.pdf)"
    tree = {
        source: note("menu", body),
        BOWL: PNG,
        ROOT + "cards/dish.md": note("soup", ""),
        REPORT: PDF,
    }
    change = Transition(Book(tree), Step("source", [move(source, dest)]))
    correct = "[Bowl](../recipes/bowl.png) [Recipe](../cards/dish.md) [List](../cards/report.pdf)"
    change.verify({**change.draft.tree, dest: note("menu", correct)})
    with pytest.raises(pytest.fail.Exception):
        change.verify(change.draft.tree)


def test_model_moving_target_repairs_id_fallback_and_keeps_prefixes():
    source, dest = ROOT + "cards/dish.md", ROOT + "cards/stew.md"
    body = "[A](soup.md) [B](/knowledge/cards/dish.md) [C](knowledge/cards/dish.md)"
    tree = {MENU: note("menu", body), source: note("soup", "")}
    change = Transition(Book(tree), Step("target", [move(source, dest)]))
    correct = (
        "[A](cards/stew.md) [B](/knowledge/cards/stew.md) [C](knowledge/cards/stew.md)"
    )
    change.verify({**change.draft.tree, MENU: note("menu", correct)})
    for wrong in (
        correct.replace("cards/stew.md", "soup.md", 1),
        correct.replace("/knowledge/", "knowledge/"),
        correct.replace("(knowledge/", "("),
    ):
        with pytest.raises(pytest.fail.Exception):
            change.verify({**change.draft.tree, MENU: note("menu", wrong)})


def test_model_leaves_unrelated_and_disabled_fallbacks_alone():
    body = "[Bowl](bowl.png) [List](report.pdf)"
    tree = {MENU: note("menu", body), BOWL: PNG, REPORT: PDF, ROOT + "plate.png": PNG}
    ops = [
        move(REPORT, ROOT + "garden/report.pdf", update_links=False),
        move(ROOT + "plate.png", ROOT + "dish.png"),
    ]
    change = Transition(Book(tree), Step("unrelated", ops))
    change.verify(change.draft.tree)
    for wrong in (
        body.replace("bowl.png", "recipes/bowl.png"),
        body.replace("report.pdf", "garden/report.pdf"),
    ):
        with pytest.raises(pytest.fail.Exception):
            change.verify({**change.draft.tree, MENU: note("menu", wrong)})


def test_model_repairs_a_captured_fallback():
    body = "[Bowl](bowl.png)"
    tree = {MENU: note("menu", body), BOWL: PNG, ROOT + "plate.png": b"other"}
    change = Transition(
        Book(tree), Step("capture", [move(ROOT + "plate.png", ROOT + "bowl.png")])
    )
    change.verify({**change.draft.tree, MENU: note("menu", "[Bowl](recipes/bowl.png)")})
    with pytest.raises(pytest.fail.Exception):
        change.verify(change.draft.tree)


@pytest.mark.parametrize("seed", SEEDS, ids=lambda n: f"seed-{n}")
def test_model_walk(seed):
    for scenario in (None, *INTERACTIONS):
        rng = random.Random(seed)
        if scenario:
            tree, actions = scenario(seed, rng)
            book = Book(tree)
        else:
            book = Book(kitchen(True))
            actions = steps(rng, True, lambda: book)
        for number, step in enumerate(actions, 1):
            if number > STEPS:
                break
            try:
                transition = Transition(book, step)
                book = transition.verify(transition.example())
            except (Exception, pytest.fail.Exception) as exc:
                exc.add_note(f"seed {seed}, step {number}: {step.label}")
                raise
