"""Follow links in the files themselves, then compare Git, the API and the index."""

from __future__ import annotations

import json
import os
import posixpath as path
import random
import re
import unicodedata
from collections import defaultdict
from dataclasses import dataclass
from functools import lru_cache
from urllib.parse import quote, unquote, urlsplit

import pytest
import yaml

from tests._forge_fake import blob_id
from tests._kb_api import ANNA, BASE, HOME, REPO, postgres, stage  # noqa: F401

NOTES = f"{BASE}/notes"
FEED = f"{BASE}/changes"
SEEDS = range(int(os.getenv("KB_MOVES_SEEDS", "4")))
SOUP = "knowledge/recipes/soup.md"
CARD = "knowledge/west/card.md"
WINTER = "knowledge/cards/winter.md"
MENU = "knowledge/menu.md"
EDITION = "knowledge/recipes/v1.2.md"
BREAD = "knowledge/recipes/bread.md"


def kitchen():
    return {
        SOUP: "# Soup\n\n## Salt\n- Water  \n[[./bread]]\n",
        MENU: (
            "---\nid: menu\naliases: [Supper]\nrelated: [soup, missing]\n"
            "title: '[[soup]] in [[summer]]'\n"
            "first: &course '[[soup]] with [[bag]]'\nsecond: *course\n"
            "side: '[[soup#Salt|pinch]]'  # keep\n"
            "see: '[First](recipes/soup.md)'\n---\n"
            "# Menu\n[[soup]] [[SOUP.md]] [[soup#Salt]] [[soup|Hot]] ![[soup]]\n"
            "| Dish |\n| --- |\n| [[soup\\|First]] |\n"
            "[[recipes/soup]] [[knowledge/recipes/soup.md]] [[/knowledge/recipes/soup]]\n"
            "[[List]] [[brew]] [[Cafe\u0301]] [[Treat]] [[missing]] [[#Salt]]\n"
            "[[v1.2]] [[recipes/v1.2]]\n"
            "[web](https://example.invalid/soup.md) [site](//site/soup.md) "
            "[mail](mailto:soup@example.invalid) [here](#Salt)\n"
            "`[[soup]] [[pie]]`\n```md\n[[soup]] [pot](recipes/soup.md) [[basket]]\n```\n"
        ),
        CARD: "# Card\n[[list]] [[soup]] [[fruit/pear]] [[party]]\n",
        WINTER: (
            "---\r\nid: winter\r\n---\r\n# Winter\r\n"
            '[pot](../recipes/soup.md#Salt "Season")  \r\n'
            "![dish](<../recipes/soup.md#Salt>) [[../recipes/soup]]\r\n"
            "[drink](../drinks/iced%20tea.md) [glass](<../drinks/iced tea.md>)\r\n"
            "![plate](plate.png) ![[plate.png]] [[./spring]]\r\n"
        ),
        "knowledge/west/List.md": "---\nid: west-list\n---\n# West\n[[west/card]]\n",
        "knowledge/east/list.md": "---\nid: east-list\n---\n# East\n[[soup]]\n",
        "knowledge/cards/spring.md": "# Spring\n[[./winter.md]] [[east/list]]\n",
        "knowledge/cards/plate.png": "blue",
        "knowledge/sets/new/plate.png": "red",
        "knowledge/drinks/iced tea.md": "---\nid: brew\naliases: [Café]\n---\n# Tea\n",
        BREAD: "# Bread\n[pot](./soup.md) [[./soup]] [[v1.2]]\n",
        EDITION: "---\nid: edition\n---\n# Recipes\n[[bread]]\n",
        "knowledge/recipes/fruit/pear.md": "# Pear\n[[Supper]] [[soup]]\n",
        "knowledge/recipes/cake.md": "---\nid: cake\naliases: [Treat]\n---\n# Cake\n",
        "knowledge/recipes/pie.md": "---\nid: pie\naliases: [Treat]\n---\n# Pie\n",
        "knowledge/cards/summer.md": "# Summer\n[soup](/knowledge/recipes/soup.md)\n",
        "knowledge/cards/autumn.md": "# Autumn\n[pots](knowledge/recipes/soup.md) [[CAFE\u0301]]\n",
        "knowledge/party.md": "---\ntags: [party]\n---\n# Party\n[[winter]] [[bread]] [[snack]] [[ice]]\n",
        "knowledge/shopping/bag.md": "# Bag\n[[soup]] [[bread]] [[party]]\n[pot](./recipes/soup.md)\n",
        "knowledge/shopping/basket.md": "# Basket\n[[bag]] [more](../../docs/soup.md) [[../../docs/soup]]\n",
        "knowledge/index.md": "# Index\n[[soup]] [[winter]]\n",
        "knowledge/log.md": "# Log\n[[soup#Salt]]\n",
        "docs/soup.md": "# Elsewhere\n",
        "extra/menu.md": "Outside [[soup]]\n",
    }


@lru_cache(maxsize=1024)
def fold(value):
    return unicodedata.normalize("NFC", value).casefold()


HEADER = re.compile(r"---\r?\n(.*?)^---\r?\n", re.M | re.S)


@lru_cache(maxsize=256)
def header(text):
    match = HEADER.match(text)
    try:
        return yaml.safe_load(match[1]) if match else {}
    except yaml.YAMLError:
        return None


@dataclass(frozen=True)
class Link:
    start: int
    end: int
    raw: str
    kind: str
    fixed: bool

    @property
    def markdown(self):
        return self.kind in ("angle", "dest")

    @property
    def target(self):
        return unquote(self.raw) if self.markdown else self.raw

    @property
    def markdown_base(self):
        if fold(self.target).lstrip("/").startswith("knowledge/"):
            return "root"
        return "knowledge" if self.target.startswith("/") else "relative"


# Just the syntax used in this kitchen. Keep offsets in the original file.
LINK = re.compile(
    r"\[\[(?P<wiki>[^\]#|\\\n]+)(?:#[^\]|\\\n]*)?(?:\\?\|[^\]\n]*)?\]\]"
    r"|\[[^\[\]\n]*\]\((?:<(?P<angle>[^>#\n]+)(?:#[^>\n]*)?>"
    r'|(?P<dest>[^#)\s]+)(?:#[^)\s]*)?)(?: "[^"\n]*")?\)'
)
CODE = re.compile(r"^```.*?^```|`[^`\n]+`", re.M | re.S)
RESERVED = {"id", "title", "type", "status", "tags", "aliases", "superseded_by"}


def fixed_values(h):
    """YAML aliases of a value share its node and its offset in the source."""
    seen = set()
    for key, value in yaml.compose(h[1]).value:
        if key.value in RESERVED or value in seen:
            yield h.start(1) + value.start_mark.index, h.start(1) + value.end_mark.index
        seen.add(value)


@lru_cache(maxsize=512)
def links(text):
    fixed = [m.span() for m in CODE.finditer(text)]
    h = HEADER.match(text)
    if h and header(text):
        fixed.extend(fixed_values(h))
    found = []
    for m in LINK.finditer(text):
        name = m.lastgroup
        raw = m[name]
        if name != "wiki" and (urlsplit(raw).scheme or raw.startswith("//")):
            continue
        found.append(
            Link(*m.span(name), raw, name, any(a <= m.start() < b for a, b in fixed))
        )
    if h:
        for row in re.finditer(r"^related: \[(.*)\]", text[: h.end()], re.M):
            for m in re.finditer(r"[^, ][^,]*", row[1]):
                start = row.start(1) + m.start()
                found.append(
                    Link(
                        start,
                        start + len(m[0]),
                        m[0],
                        "related",
                        any(a <= start < b for a, b in fixed),
                    )
                )
    return sorted(found, key=lambda link: link.start)


class Folder:
    def __init__(self, files):
        self.files = files
        self.names = defaultdict(list)
        self.aliases = defaultdict(set)
        self.paths = {}
        self.markdown = {}
        self.lookup = {}
        for p, text in files.items():
            if not p.startswith("knowledge/"):
                continue
            self.lookup[fold(p)] = p
            self.names[fold(path.basename(p))].append(p)
            if not p.endswith(".md"):
                continue
            self.markdown[p] = text
            fields = header(text)
            if p in ("knowledge/index.md", "knowledge/log.md") or fields is None:
                continue
            name = fields.get("id", path.basename(p)[:-3])
            assert name not in self.paths, name
            self.paths[name] = p
            for alias in fields.get("aliases", []):
                self.aliases[fold(alias)].add(p)
        self.ids = {p: name for name, p in self.paths.items()}

    def changes_from(self, before):
        for name in before.paths.keys() | self.paths.keys():
            old, new = before.paths.get(name), self.paths.get(name)
            if old != new or before.files[old] != self.files[new]:
                yield name, old, new

    def resolve(self, source, link):
        target = fold(link.target)
        base = path.basename(target)
        picture = not base.endswith(".md") and (
            link.markdown or (path.splitext(base)[1] and base + ".md" not in self.names)
        )
        file = target if picture or target.endswith(".md") else target + ".md"
        folder = fold(path.dirname(source))
        if "/" in target or link.markdown:
            rooted = file.lstrip("/")
            relative = path.normpath(path.join(folder, file))
            start = relative
            if rooted.startswith("knowledge/"):
                start = path.normpath(rooted)
            elif target.startswith("/"):
                start = path.normpath("knowledge/" + rooted)
            if not start.startswith("knowledge/"):
                return None, "outside"
            for rule, candidate in (
                ("relative", relative),
                ("root", rooted),
                ("knowledge", "knowledge/" + rooted),
            ):
                if p := self.lookup.get(path.normpath(candidate)):
                    return p, rule
            if not link.markdown:
                ends = [p for k, p in self.lookup.items() if k.endswith("/" + file)]
                if len(ends) == 1:
                    return ends[0], "suffix"
                return None, "open"
        candidates = self.names.get(path.basename(file))
        if candidates:

            def rank(p):
                key = fold(p)
                return (not key.startswith(folder + "/"), len(key), key)

            return min(candidates, key=rank), "name"
        if not picture:
            stem = path.basename(target).removesuffix(".md")
            for name, p in self.paths.items():
                if fold(name) == stem:
                    return p, "id"
            aliases = self.aliases[stem]
            if len(aliases) == 1:
                return next(iter(aliases)), "alias"
        return None, "file" if picture else "open"

    def graph(self):
        outgoing, incoming, missing = (defaultdict(set) for _ in range(3))
        for name, p in self.paths.items():
            for link in links(self.files[p]):
                target, rule = self.resolve(p, link)
                if target in self.ids:
                    outgoing[name].add(self.ids[target])
                    incoming[self.ids[target]].add(name)
                elif rule == "open" and path.splitext(fold(link.target))[1] in (
                    "",
                    ".md",
                ):
                    missing[name].add(link.raw)
        return {
            name: (outgoing[name], incoming[name], missing[name]) for name in self.paths
        }

    def spelling(self, link, rule, source, target):
        # A Markdown reader uses the written starting point even when lookup fell back.
        if link.markdown:
            rule = link.markdown_base
        if rule == "relative":
            new = path.relpath(target, path.dirname(source))
            if (
                link.raw.startswith("./") or (not link.markdown and "/" not in new)
            ) and not new.startswith("../"):
                new = "./" + new
        elif rule == "root":
            new = ("/" if link.raw.startswith("/") else "") + target
        elif rule == "knowledge" or len(self.names[fold(path.basename(target))]) > 1:
            new = ("/" if link.raw.startswith("/") else "") + target.removeprefix(
                "knowledge/"
            )
        elif rule == "suffix":
            new = "/".join(target.split("/")[-(1 + link.raw.count("/")) :])
        else:
            new = path.basename(target)
        if not link.target.lower().endswith(".md"):
            new = new.removesuffix(".md")
        if link.kind == "dest" or "%" in link.raw:
            new = quote(new)
        return new


STRENGTH = {"alias": 1, "id": 2, "name": 3}


@dataclass
class Moves:
    before: Folder
    paths: dict[str, str]
    enabled: set[str]

    def destination(self, p):
        return self.paths.get(p, p)

    def affected(self, p, old, now):
        if old in self.paths:
            return old in self.enabled
        return p in self.enabled or any(self.paths[src] == now for src in self.enabled)


def rewrite(draft, after, moves):
    """Only substitute the target spans whose meaning would change."""
    changed = {}
    for p, text in draft.markdown.items():
        dest = moves.destination(p)
        result = text
        for link in reversed(links(text)):
            old, rule = moves.before.resolve(p, link)
            if not old or link.fixed:
                continue
            want = moves.destination(old)
            now, by = after.resolve(dest, link)
            if not moves.affected(p, old, now):
                continue
            if (
                now == want
                and STRENGTH.get(by, 4) >= STRENGTH.get(rule, 4)
                and (not link.markdown or by == link.markdown_base)
            ):
                continue
            new = after.spelling(link, rule, dest, want)
            result = result[: link.start] + new + result[link.end :]
        if text != result:
            changed[dest] = result
    return changed


def check_meaning(draft, actual, moves):
    for p, text in draft.markdown.items():
        dest = moves.destination(p)
        for link, new in zip(links(text), links(actual.files[dest]), strict=True):
            target, _ = moves.before.resolve(p, link)
            now, _ = actual.resolve(dest, link)
            if not target or link.fixed or not moves.affected(p, target, now):
                assert new.raw == link.raw
            else:
                assert actual.resolve(dest, new)[0] == moves.destination(target), (
                    p,
                    link,
                    new,
                )


def update(name, **changes):
    return {"op": "update", "id": name, **changes}


def version(folder, name):
    return blob_id(folder.files[folder.paths[name]])


def keep_id(text, name, dest):
    if "id" in header(text) or path.basename(dest) == name + ".md":
        return text
    line = "\r\n" if "\r\n" in text else "\n"
    if h := HEADER.match(text):
        return text[: h.end(1)] + f"id: {name}{line}" + text[h.end(1) :]
    return line.join(("---", f"id: {name}", "---", text))


@dataclass
class Plan:
    original: Folder
    moves: Moves
    replacements: dict
    final: Folder

    @classmethod
    def make(cls, before, ops, snapshots, created=None):
        # Apply edits first, leaving each text at the path its links were written for.
        draft = before.files.copy()
        moves = Moves(before, {}, set())
        for op in ops:
            kind = op["op"]
            name = op.get("id")
            if kind == "create":
                draft[op["path"]] = (
                    f"---\nid: {name}\ntitle: {op['title']}\ncreated: {created}\n"
                    f"type: plan\n---\n{op['body']}"
                )
            elif kind == "put_file":
                draft[op["path"]] = op["text"]
            elif kind == "delete_file":
                del draft[op["path"]]
            elif kind == "restore":
                source = snapshots[op["commit"]]
                p = source.paths[name]
                draft[p] = source.files[p]
            elif kind == "delete":
                del draft[before.paths[name]]
            else:
                assert kind == "update"
                p = before.paths[name]
                text = draft[p]
                if "body" in op:
                    h = HEADER.match(text)
                    text = (h[0] if h else "") + op["body"]
                if "append" in op:
                    assert text.endswith("\n")
                    line = "\r\n" if text.endswith("\r\n") else "\n"
                    if re.fullmatch(r"# [^\r\n]+\r?\n", HEADER.sub("", text, count=1)):
                        text += line
                    text += op["append"] + line
                for edit in op.get("edits", []):
                    assert text.count(edit["old"]) == 1
                    text = text.replace(edit["old"], edit["new"])
                if "folder" in op or "path" in op:
                    current = moves.destination(p)
                    dest = op.get("path") or path.join(
                        op["folder"], path.basename(current)
                    )
                    if dest != current:
                        moves.paths[p] = dest
                        if op.get("update_links", True):
                            moves.enabled.add(p)
                        else:
                            moves.enabled.discard(p)
                draft[p] = text
        for p, dest in moves.paths.items():
            draft[p] = keep_id(draft[p], before.ids[p], dest)
        original = Folder(draft)
        placed = {moves.destination(p): text for p, text in draft.items()}
        assert len(placed) == len(draft)
        replacements = {}
        if moves.enabled:
            replacements = rewrite(original, Folder(placed), moves)
        return cls(original, moves, replacements, Folder(placed | replacements))

    def verify(self, actual):
        assert actual.files == self.final.files
        assert actual.paths == {
            name: self.moves.destination(p) for name, p in self.original.paths.items()
        }
        check_meaning(self.original, actual, self.moves)

    def check_answer(self, answer, ops, before):
        batch = len(ops) > 1
        if batch:
            assert not answer["dry_run"] and not answer["repeated"]
            rows = answer["results"]
        else:
            rows = [answer]
        seen = set()
        for op, row in zip(ops, rows, strict=True):
            kind = op["op"]
            if batch:
                assert row["op"] == kind
            name = op.get("id")
            if name:
                assert row["id"] == name
            else:
                source = before if kind == "delete_file" else self.final
                assert row["id"] == source.ids.get(op["path"])
            old = before.paths.get(name)
            dest = self.final.paths.get(name, old) if name else op["path"]
            assert row["path"] == dest
            if old and name not in seen:
                assert row["previous_version"] == version(before, name)
                seen.add(name)
            if kind == "delete" and not batch:
                continue
            text = self.final.files.get(dest)
            assert row["version"] == (None if text is None else blob_id(text))
            if batch or kind == "update":
                assert row["moved_from"] == (old if old in self.moves.paths else None)
        if batch or ops[0]["op"] == "update":
            expected = [
                {"id": self.final.ids.get(p), "path": p, "version": blob_id(text)}
                for p, text in sorted(self.replacements.items())
                if p not in self.moves.paths.values()
            ]
            assert sorted(answer["links_updated"], key=lambda r: r["path"]) == expected


def random_batch(dice, tree, n, wrong):
    size = dice.randint(4 if wrong else 2, 12)
    names = dice.sample(sorted(tree.paths), size)
    ops = []
    for i, name in enumerate(names):
        tag = f"tray-{n}-{i}"
        choice = dice.choice(("path", "folder", "append", "body", "put"))
        if i == 0 or choice == "path":
            op = update(name, path=f"knowledge/shelf-{n}/{tag}.md")
        elif choice == "folder":
            op = update(name, folder=f"knowledge/{tag}")
        elif choice == "append":
            op = update(name, append=f"- {tag}")
        elif choice == "body":
            op = update(
                name, body=f"# {tag}\n[[missing]]\n", version=version(tree, name)
            )
        else:
            op = {"op": "put_file", "path": f"knowledge/{tag}.md", "text": f"# {tag}\n"}
        ops.append(op)
    errors = []
    if wrong:
        bad, missing, skipped = sorted(dice.sample(range(1, size), 3))
        ops[missing] = {"op": "delete", "id": "absent"}
        # A later mistake about the same note or path must go unjudged.
        if dice.choice([True, False]):
            ops[bad] = update(names[bad], append="Salt", version="a" * 40)
            ops[skipped] = update(names[bad], edits=[{"old": "Never here", "new": "x"}])
            first = (bad, 412, "version_changed")
        else:
            taken = tree.paths[names[skipped]]
            ops[bad] = update(names[bad], path=taken)
            ops[skipped] = update(names[missing], path=taken)
            first = (bad, 409, "path_exists")
        errors = [first, (missing, 404, "not_found")]
    return ops, errors


class Walk:
    def __init__(self, seed):
        self.dice = random.Random(seed)
        self.tree = Folder(kitchen())
        self.snapshots = {}
        self.history = defaultdict(list)

    def record(self, commit, after, ops=()):
        before = self.tree if self.snapshots else Folder({})
        restored = {op["id"] for op in ops if op["op"] == "restore"}
        for name, old, new in after.changes_from(before):
            if name in restored:
                kind = "restored"
            elif not new:
                kind = "deleted"
            elif not old:
                kind = "created"
            else:
                kind = "moved" if new != old else "changed"
            self.history[name].append(
                (
                    commit,
                    kind,
                    new or old,
                    old if kind == "moved" else None,
                    version(after, name) if new else None,
                )
            )
        self.snapshots[commit] = self.tree = after

    def steps(self):
        dish = self.dice.choice(["chowder", "broth", "stock"])
        yield (
            [
                update(
                    "soup",
                    path=f"knowledge/recipes/{dish}.md",
                    edits=[{"old": "- Water", "new": "- Stock"}],
                    version=version(self.tree, "soup"),
                )
            ],
            [],
        )
        yield [update("winter", folder="knowledge/sets/new")], []
        # The new filename would take a link away from the note with that id.
        yield [update("cake", path="knowledge/recipes/brew.md")], []
        yield [update("card", folder="knowledge/east")], []
        tea = self.tree.paths["brew"]
        yield {tea: self.tree.files[tea].replace("[Café]", "[Café, ice]")}, []
        yield [update("brew", path="knowledge/drinks/cold tea.md")], []
        yield (
            [
                update("bread", path="knowledge/loaf.md", update_links=False),
                update("edition", path="knowledge/recipes/v2.1.md", update_links=True),
            ],
            [],
        )
        folder = self.dice.choice(["cards", "recipes", "east"])
        yield (
            [
                {
                    "op": "create",
                    "id": "snack",
                    "title": "Snack",
                    "type": "plan",
                    "path": f"knowledge/{folder}/snack.md",
                    "body": "See [[party]]\n",
                }
            ],
            [],
        )
        snack = self.history["snack"][-1][0]
        yield [{"op": "delete", "id": "snack"}], []
        raw = "knowledge/tray.md"
        yield (
            [
                {"op": "restore", "id": "snack", "commit": snack},
                {"op": "put_file", "path": raw, "text": "# Tray\n[[party]]\n"},
            ],
            [],
        )
        # Both versions refer to the same read. The second edit uses the first.
        v = version(self.tree, "basket")
        yield (
            [
                update("basket", append="Milk", version=v),
                update("basket", edits=[{"old": "Milk", "new": "Cream"}], version=v),
                {"op": "delete_file", "path": raw},
            ],
            [],
        )
        actions = [
            "batch",
            "batch",
            "batch",
            "wrong",
            "wrong",
            "rename",
            "folder",
            "without",
            "push-move",
            "push-edit",
            "pair",
            "delete-restore",
        ]
        self.dice.shuffle(actions)
        for n, action in enumerate(actions):
            tree = self.tree
            if action in ("batch", "wrong"):
                yield random_batch(self.dice, tree, n, action == "wrong")
                continue
            name, other = self.dice.sample(sorted(tree.paths), 2)
            if action == "delete-restore":
                source = self.history[name][-1][0]
                remove = {"op": "delete", "id": name, "version": version(tree, name)}
                yield [remove, update(other, append="More salt")], []
                yield [{"op": "restore", "id": name, "commit": source}], []
                continue
            if action.startswith("push"):
                # Give Git a new link that the index has never seen.
                source = tree.paths[name]
                dest = source
                if action == "push-move":
                    dest = f"knowledge/push-{n}/{path.basename(source)}"
                ref = tree.paths[other].removesuffix(".md")
                line = "\r\n" if tree.files[source].endswith("\r\n") else "\n"
                text = tree.files[source] + f"{line}Pushed [[{ref}]]{line}"
                yield {source: None, dest: text}, []
                name = other
            folder = f"knowledge/set-{n}"
            dest = f"{folder}/dish-{n}.md"
            if action == "folder":
                ops = [update(name, folder=folder)]
            elif action == "without":
                ops = [update(name, path=dest, update_links=False)]
            elif action == "pair":
                ops = [
                    update(name, path=dest),
                    update(other, folder=folder, update_links=False),
                ]
            else:
                ops = [update(name, path=dest, append=f"Item {n}", update_links=True)]
            yield ops, []


def pushed(tree, changes):
    return Folder({p: t for p, t in (tree.files | changes).items() if t is not None})


async def check_index(api, token, tree):
    page = await api.get(NOTES, token, limit=500, include="links")
    assert page["cursor"] is None
    expected = tree.graph()
    assert sorted(row["id"] for row in page["notes"]) == sorted(expected)
    for row in page["notes"]:
        name = row["id"]
        assert (row["path"], row["version"]) == (tree.paths[name], version(tree, name))
        actual = row["links"]
        out, incoming, missing = expected[name]
        assert sorted(n["id"] for n in actual["outgoing"]) == sorted(out), name
        assert sorted(n["id"] for n in actual["incoming"]) == sorted(incoming), name
        assert sorted(actual["unresolved"]) == sorted(missing), name
        assert (actual["out"], actual["in"], actual["open"]) == (
            len(out),
            len(incoming),
            len(missing),
        ), name


async def check_feed(api, token, cursor, before, after):
    page = await api.get(FEED, token, since=cursor, limit=500)
    assert not page["more"]
    expected = []
    moved = set()
    for name, old, new in after.changes_from(before):
        if old and new and old != new:
            moved.add(old)
        expected.append(
            (
                new or old,
                "changed" if new else "deleted",
                name,
                old if new and new != old else None,
                version(after, name) if new else None,
            )
        )
    actual = [
        (c["path"], c["change"], c["id"], c["moved_from"], c["version"])
        for c in page["changes"]
        if c["id"] is not None
    ]
    assert actual == sorted(expected)
    assert [c["path"] for c in page["changes"]] == sorted(
        p
        for p in (before.files.keys() | after.files.keys()) - moved
        if before.files.get(p) != after.files.get(p)
    )
    return page["cursor"]


async def check_history(api, token, walk, since):
    for name, entries in walk.history.items():
        if entries[-1][0] not in since or not any(e[1] == "moved" for e in entries):
            continue
        page = await api.get(f"{NOTES}/{name}/versions", token, limit=50)
        assert page["cursor"] is None
        assert [
            (v["commit"], v["change"], v["path"], v["moved_from"], v["version"])
            for v in page["versions"]
        ] == entries[::-1], name


async def request(api, token, ops, errors):
    if len(ops) > 1:
        return await api.ask(
            "POST", FEED, token, 422 if errors else 200, json={"operations": ops}
        )
    op = ops[0].copy()
    kind = op.pop("op")
    if kind == "create":
        return await api.ask("POST", NOTES, token, 201, json=op)
    note = f"{NOTES}/{op.pop('id')}"
    if kind == "delete":
        return await api.ask("DELETE", note, token)
    if kind == "restore":
        return await api.ask("POST", f"{note}/restore", token, json=op)
    return await api.ask("PATCH", note, token, json=op)


def check_write(walk, repo, count, ops, errors, answer):
    actual = Folder(repo.files)
    if errors:
        assert len(repo.commits) == count and actual.files == walk.tree.files
        detail = answer["detail"]
        assert detail["code"] == "operations_refused"
        assert (
            sorted((e["index"], e["status"], e["code"]) for e in detail["errors"])
            == errors
        )
        assert all(e["message"] and "note" not in e for e in detail["errors"])
        return

    created = None
    if ops[0]["op"] == "create":
        created = answer["created_at"].replace("+00:00", "") + "+00:00"
    plan = Plan.make(walk.tree, ops, walk.snapshots, created)
    plan.verify(actual)
    plan.check_answer(answer, ops, walk.tree)
    if walk.tree.files == actual.files:
        assert len(repo.commits) == count and answer["commit"] is None
        return

    assert len(repo.commits) == count + 1
    commit = repo.commits[-1]
    assert commit.sha == answer["commit"]
    lines = commit.message.splitlines()
    if len(ops) > 1:
        assert lines[0] == f"kb: {len(ops)} changes"
    elif plan.moves.paths:
        assert lines[0] == f"kb: move {ops[0]['id']}"
    moves = [
        json.loads(line.removeprefix("SRW-Moved: "))
        for line in lines
        if line.startswith("SRW-Moved:")
    ]
    assert sorted(moves) == [list(pair) for pair in sorted(plan.moves.paths.items())]
    walk.record(commit.sha, plan.final, ops)


@pytest.mark.asyncio
@pytest.mark.parametrize("seed", SEEDS)
async def test_moves_and_batches(api, seed):
    walk = Walk(seed)
    repo = api.forge.repos[REPO]
    token = api.people.token(ANNA, f"knowledge:write:{HOME}")
    start = (
        dict.fromkeys(p for p in repo.files if p.startswith("knowledge/"))
        | walk.tree.files
    )
    api.forge.push(REPO, start, message="Open the kitchen")
    # A note can already have a history in the fixture's repository.
    for commit in repo.commits:
        walk.record(commit.sha, Folder(commit.files))
    assert (await api.sweep())["errors"] == 0
    await check_index(api, token, walk.tree)
    cursor = (await api.get(FEED, token, since="now"))["cursor"]
    before = walk.tree
    checked = len(repo.commits)
    for ops, errors in walk.steps():
        if isinstance(ops, dict):
            commit = api.forge.push(REPO, ops, message="More ingredients")
            walk.record(commit, pushed(walk.tree, ops))
            assert repo.files == walk.tree.files
            # The next write must discover this move or edit itself.
            continue
        count = len(repo.commits)
        answer = await request(api, token, ops, errors)
        check_write(walk, repo, count, ops, errors, answer)
        assert (await api.sweep())["errors"] == 0
        await check_index(api, token, walk.tree)
        cursor = await check_feed(api, token, cursor, before, walk.tree)
        await check_history(api, token, walk, {c.sha for c in repo.commits[checked:]})
        before = walk.tree
        checked = len(repo.commits)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "source, written, expected",
    [
        (MENU, "./soup.md", "./recipes/broth.md"),
        (CARD, "./recipes/soup.md", "../recipes/broth.md"),
        (CARD, "recipes/soup.md", "../recipes/broth.md"),
        (CARD, "/recipes/soup.md", "/recipes/broth.md"),
        (CARD, "/knowledge/soup.md", "/knowledge/recipes/broth.md"),
        (CARD, "knowledge/soup.md", "knowledge/recipes/broth.md"),
    ],
)
async def test_rename_repairs_a_markdown_path(api, source, written, expected):
    api.forge.push(REPO, {SOUP: "# Soup\n", source: f"[pot]({written})\n"})
    await api.sweep()
    await api.ask("PATCH", f"{NOTES}/soup", json={"path": "knowledge/recipes/broth.md"})
    assert api.forge.text(REPO, source) == f"[pot]({expected})\n"


@pytest.mark.asyncio
async def test_rename_preserves_reserved_and_shared_header_values(api):
    fixed = (
        "---\ntitle: '[[soup]]'\naliases: ['[[soup]]']\n"
        "first: &course '[[soup]]'\nsecond: *course\n"
    )
    fields = "related: [soup]\nside: '[[soup]]'  # keep\n---\n"
    api.forge.push(REPO, {SOUP: "# Soup\n", MENU: fixed + fields})
    await api.sweep()
    await api.ask("PATCH", f"{NOTES}/soup", json={"path": "knowledge/recipes/broth.md"})
    assert api.forge.text(REPO, MENU) == fixed + fields.replace("soup", "broth")


@pytest.mark.asyncio
async def test_paths_outside_knowledge_are_neither_open_nor_rewritten(api):
    text = "[pot](../docs/soup.md) [[../docs/soup]]\n"
    api.forge.push(REPO, {SOUP: "# Soup\n", MENU: text})
    await api.sweep()
    links = (await api.get(f"{NOTES}/menu", include="links"))["links"]
    moved = await api.ask("PATCH", f"{NOTES}/soup", json={"path": "knowledge/broth.md"})
    assert api.forge.text(REPO, MENU) == text
    assert moved["links_updated"] == []
    assert links["outgoing"] == links["unresolved"] == []


@pytest.mark.asyncio
async def test_mixed_moves_only_repair_links_for_the_enabled_move(api):
    api.forge.push(
        REPO,
        {
            BREAD: "[[v1.2]] [pot](./soup.md) [list](./v1.2.md)\n",
            EDITION: "---\nid: edition\n---\n[[bread]]\n",
            SOUP: "# Soup\n",
            MENU: "[[bread]] [[v1.2]]\n",
        },
    )
    await api.sweep()
    loaf, book = "knowledge/loaf.md", "knowledge/recipes/v2.1.md"
    result = await api.ask(
        "POST",
        FEED,
        json={
            "operations": [
                update("bread", path=loaf, update_links=False),
                update("edition", path=book, update_links=True),
            ]
        },
    )
    assert (
        api.forge.text(REPO, loaf)
        == "---\nid: bread\n---\n[[v2.1]] [pot](./soup.md) [list](./recipes/v2.1.md)\n"
    )
    assert api.forge.text(REPO, book) == "---\nid: edition\n---\n[[bread]]\n"
    menu = "[[bread]] [[v2.1]]\n"
    assert api.forge.text(REPO, MENU) == menu
    assert result["links_updated"] == [
        {"path": MENU, "id": "menu", "version": blob_id(menu)}
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "source, dest, expected",
    [
        ("knowledge/recipes/menu.md", "knowledge/cards/menu.md", "[[./broth]]"),
        ("knowledge/cards/menu.md", "knowledge/recipes/menu.md", "[[./soup]]"),
    ],
)
async def test_mixed_moves_resolve_relative_links_at_the_old_path(
    api, source, dest, expected
):
    api.forge.push(REPO, {source: "[[./soup]]", SOUP: "# Soup\n"})
    await api.sweep()
    await api.ask(
        "POST",
        FEED,
        json={
            "operations": [
                update("menu", path=dest, update_links=False),
                update("soup", path=path.join(path.dirname(dest), "broth.md")),
            ]
        },
    )
    assert api.forge.text(REPO, dest) == expected


@pytest.mark.asyncio
async def test_intermediate_name_does_not_claim_an_open_link(api):
    api.forge.push(REPO, {SOUP: "# Soup\n", MENU: "[[soup]] [[stew]]\n"})
    await api.sweep()
    await api.ask(
        "POST",
        FEED,
        json={
            "operations": [
                update("soup", path="knowledge/stew.md"),
                update("soup", path="knowledge/broth.md"),
            ]
        },
    )
    assert api.forge.text(REPO, MENU) == "[[broth]] [[stew]]\n"


@pytest.mark.asyncio
async def test_changes_that_cancel_leave_the_original_version(api):
    repo = api.forge.repos[REPO]
    head = repo.commits[-1].sha
    before = await api.get(f"{NOTES}/shopping")
    ops = [
        update("shopping", append="Flour"),
        update("shopping", body=before["body"], version=before["version"]),
    ]
    answer = await api.ask("POST", FEED, json={"operations": ops})
    assert answer["commit"] is None and repo.commits[-1].sha == head
    assert [r["version"] for r in answer["results"]] == [before["version"]] * 2
    assert not answer["links_updated"]


@pytest.mark.asyncio
async def test_no_unlinkable_component_in_a_move(api):
    initial = api.forge.repos[REPO].commits[-1].sha
    for fields in (
        {"folder": "knowledge/b[ag]"},
        {"path": "knowledge/a#b/list.md"},
        {"path": "knowledge/list.md.md"},
    ):
        answer = await api.ask("PATCH", f"{NOTES}/shopping", status=422, json=fields)
        assert answer["detail"]["code"] == "invalid_path"
    assert api.forge.repos[REPO].commits[-1].sha == initial


@pytest.mark.asyncio
async def test_an_empty_version_must_not_authorize_a_move(api):
    initial = api.forge.repos[REPO].commits[-1].sha
    await api.ask(
        "PATCH",
        f"{NOTES}/shopping",
        status=422,
        json={"path": "knowledge/list.md", "version": ""},
    )
    assert api.forge.repos[REPO].commits[-1].sha == initial


@pytest.mark.asyncio
async def test_an_empty_version_must_not_authorize_a_batch_delete(api):
    initial = api.forge.repos[REPO].commits[-1].sha
    ops = [
        update("party", append="Plates"),
        {"op": "delete", "id": "shopping", "version": ""},
    ]
    await api.ask("POST", FEED, status=422, json={"operations": ops})
    assert api.forge.repos[REPO].commits[-1].sha == initial


@pytest.mark.asyncio
async def test_long_open_name_and_a_link_from_an_older_index(api):
    long_name = "ingredient-" + "a" * 100
    api.forge.push(REPO, {MENU: f"[[soup]] [[{long_name}]]\n"})
    await api.sweep()
    assert (
        await api.pool.execute(
            "UPDATE knowledge_links SET target_ref = NULL WHERE kb_id = $1 AND target_ref = 'soup'",
            HOME,
        )
        == "UPDATE 1"
    )
    menu = f"{NOTES}/menu"
    before = (await api.get(menu, include="links"))["links"]
    assert sorted(before["unresolved"]) == [long_name, "soup"]
    api.forge.push(REPO, {SOUP: "---\nid: lunch\n---\n# Soup\n"})
    await api.sweep()
    after = (await api.get(menu, include="links"))["links"]
    assert after["unresolved"] == [long_name]
    assert [n["id"] for n in after["outgoing"]] == ["lunch"]


@pytest.mark.asyncio
async def test_a_file_name_must_not_fall_back_to_an_alias(api):
    soup = "---\nid: lunch\naliases: [soup]\n---\n# Soup\n"
    api.forge.push(REPO, {SOUP: soup, MENU: "[[soup]]\n"})
    await api.sweep()
    await api.ask(
        "PATCH", f"{NOTES}/lunch", json={"path": "knowledge/recipes/broth.md"}
    )
    assert api.forge.text(REPO, MENU) == "[[broth]]\n"


@pytest.mark.asyncio
async def test_a_shorter_path_wins_after_case_folding(api):
    api.forge.push(
        REPO,
        {
            "knowledge/soup.md": "# Soup\n",
            "knowledge/recipes/Soup.md": "---\nid: stew\n---\n# Stew\n",
            MENU: "[[Soup]]\n",
        },
    )
    await api.sweep()
    note = await api.get(f"{NOTES}/menu", include="links")
    await api.ask("PATCH", f"{NOTES}/soup", json={"path": "knowledge/broth.md"})
    assert (
        [n["id"] for n in note["links"]["outgoing"]],
        api.forge.text(REPO, MENU),
    ) == (["soup"], "[[broth]]\n")


def test_model_resolves_paths_names_ids_and_aliases():
    tree = Folder(kitchen())
    assert tree.graph()["menu"] == (
        {"soup", "brew", "east-list", "pie", "basket", "edition", "summer", "bag"},
        {"pear"},
        {"missing", "Treat"},
    )
    assert tree.graph()["card"][0] == {"soup", "west-list", "pear", "party"}
    assert tree.graph()["winter"][0] == {"soup", "brew", "spring"}
    examples = links(tree.files[MENU])
    assert [link.raw for link in examples if link.fixed] == [
        "soup",
        "summer",
        "soup",
        "bag",
        "soup",
        "pie",
        "soup",
        "recipes/soup.md",
        "basket",
    ]
    assert [link.raw for link in examples if link.kind == "related"] == [
        "soup",
        "missing",
    ]
    for raw, kind, expected in (
        ("[[list]]", "name", "knowledge/west/List.md"),
        ("[[v1.2]]", "name", EDITION),
        ("[external](../../docs/soup.md)", "outside", None),
        ("[[recipes/soup]]", "knowledge", SOUP),
        ("[[fruit/pear]]", "suffix", "knowledge/recipes/fruit/pear.md"),
        ("[pot](../recipes/soup.md)", "relative", SOUP),
        ("[pot](gone/soup.md)", "name", SOUP),
        ("[drink](gone/brew.md)", "id", "knowledge/drinks/iced tea.md"),
        ("[drink](gone/Caf%C3%A9.md)", "alias", "knowledge/drinks/iced tea.md"),
        ("[[/knowledge/recipes/soup]]", "root", SOUP),
        ("[[BREW]]", "id", "knowledge/drinks/iced tea.md"),
        ("[[Cafe\u0301]]", "alias", "knowledge/drinks/iced tea.md"),
        ("[[Treat]]", "open", None),
    ):
        [link] = links(raw)
        assert tree.resolve(CARD, link) == (expected, kind)


def test_model_checks_meaning_and_untouched_bytes_separately():
    tree = Folder(kitchen())
    dest = "knowledge/recipes/hot soup.md"
    plan = Plan.make(tree, [update("soup", path=dest)], {})
    files = plan.final.files
    assert files[dest] == "---\nid: soup\n---\n" + tree.files[SOUP]
    assert files[WINTER] == tree.files[WINTER].replace(
        "(../recipes/soup.md", "(../recipes/hot%20soup.md"
    ).replace("/soup", "/hot soup")
    assert "related: [hot soup, missing]" in files[MENU]
    assert "[[hot soup\\|First]]" in files[MENU]
    assert files[MENU].endswith(tree.files[MENU][tree.files[MENU].index("[web]") :])
    plan.verify(plan.final)
    with pytest.raises(AssertionError):
        check_meaning(
            tree,
            Folder(files | {CARD: files[CARD].replace("[[list]]", "[[east/list]]")}),
            plan.moves,
        )
    for damaged in (
        files[WINTER].replace("\r", ""),
        files[WINTER].replace("Season", "Mix"),
    ):
        with pytest.raises(AssertionError):
            plan.verify(Folder(files | {WINTER: damaged}))


def test_model_rewrites_a_path_even_if_the_name_alone_would_work():
    tree = Folder(kitchen())
    moved = Plan.make(tree, [update("winter", folder="knowledge/sets/new")], {})
    winter = moved.final.paths["winter"]
    text = moved.final.files[winter]
    assert "![plate](../../cards/plate.png) ![[cards/plate.png]]" in text
    assert "[drink](../../drinks/iced%20tea.md)" in text
    renamed = Plan.make(
        moved.final, [update("brew", path="knowledge/drinks/cold tea.md")], {}
    )
    text = renamed.final.files[winter]
    assert (
        "[drink](../../drinks/cold%20tea.md) [glass](<../../drinks/cold tea.md>)"
        in text
    )


@pytest.mark.parametrize("seed", SEEDS)
def test_model_walk(seed):
    walk = Walk(seed)
    walk.record("start", walk.tree)
    for i, (ops, errors) in enumerate(walk.steps()):
        if isinstance(ops, dict):
            walk.record(str(i), pushed(walk.tree, ops))
        elif not errors:
            plan = Plan.make(
                walk.tree, ops, walk.snapshots, "2026-01-01T00:00:00+00:00"
            )
            plan.verify(plan.final)
            if plan.final.files != walk.tree.files:
                walk.record(str(i), plan.final, ops)
    assert [e[1] for e in walk.history["snack"][:3]] == [
        "created",
        "deleted",
        "restored",
    ]
