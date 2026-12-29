"""Moving files changes the spelling of links, never what they name."""

import posixpath
import random
import time
from urllib.parse import quote, unquote

import pytest

from shared.runtime.knowledge.note_header import parse_note
from shared.runtime.knowledge.note_links import Named, Names, link_targets, repoint

HERE = "knowledge/party/menu.md"
SOUP = "knowledge/recipes/soup.md"
NEW = "knowledge/food/Pea soup.md"


def move(text, moved, *, at=HERE, extra=()):
    notes = [Named(at, "menu"), Named(SOUP, "soup", ("Start",)), *extra]
    after = [Named(moved.get(n.path, n.path), n.id, n.aliases) for n in notes]
    return repoint(
        text,
        at=at,
        now_at=moved.get(at, at),
        before=Names([n.path for n in notes], notes),
        after=Names([n.path for n in after], after),
        moved=moved,
    )


@pytest.mark.parametrize(
    ("ref", "markdown", "path"),
    [
        ("soup", False, "party/sub/soup.md"),
        ("soup", True, None),
        ("//recipes/soup.md", True, None),
        ("https://market.invalid/soup.md", True, None),
        ("../soup.md", True, "soup.md"),
        ("../old/soup.md", True, "party/sub/soup.md"),
        ("/knowledge/soup", False, "soup.md"),
        ("knowledge/soup.md", True, "soup.md"),
        ("sub/soup", False, "party/sub/soup.md"),
        ("recipes/hot", False, "deep/recipes/hot.md"),
        ("cold", False, "a/cold.md"),
        ("dinner", False, "party/menu.md"),
        ("IDEA", False, "party/menu.md"),
        ("shared", False, None),
        ("CAFÉ", False, "drinks/cafe\u0301.md"),
        ("STRASSE", False, "Straße.md"),
        ("./Cake.md", True, "party/Cake.md"),
        ("cake", False, "party/Cake.md"),
        ("Суп", False, "еда/суп.md"),
        ("pie%20plate.png", True, "art/pie plate.png"),
        ("pie plate.png", False, "art/pie plate.png"),
    ],
)
def test_first_matching_name(ref, markdown, path):
    notes = [
        Named(HERE, "dinner", ("idea", "shared")),
        Named(SOUP, "idea2", ("shared",)),
    ]
    files = [
        HERE,
        SOUP,
        "knowledge/party/sub/soup.md",
        "knowledge/soup.md",
        "knowledge/deep/recipes/hot.md",
        "knowledge/drinks/cafe\u0301.md",
        "knowledge/Straße.md",
        "knowledge/party/Cake.md",
        "knowledge/party/cake.md",
        "knowledge/еда/суп.md",
        "knowledge/art/pie plate.png",
        "knowledge/b/cold.md",
        "knowledge/a/cold.md",
    ]
    assert Names(reversed(files), notes).path_of(ref, at=HERE, markdown=markdown) == (
        "knowledge/" + path if path else None
    )


@pytest.mark.parametrize(
    ("original", "expected"),
    [
        ("[[soup]]", "[[Pea soup]]"),
        ("[[ soup.md#^here\\|label ]]", "[[ Pea soup.md#^here\\|label ]]"),
        ("![[soup#One|small]]", "![[Pea soup#One|small]]"),
        ("[[recipes/soup#Top]]", "[[food/Pea soup#Top]]"),
        ("[[../recipes/soup]]", "[[../food/Pea soup]]"),
        ("[[knowledge/recipes/soup.md]]", "[[knowledge/food/Pea soup.md]]"),
        ("[[/knowledge/recipes/soup]]", "[[/knowledge/food/Pea soup]]"),
        (
            '[a](../recipes/soup.md#b "my title")',
            '[a](../food/Pea%20soup.md#b "my title")',
        ),
        ('![a](<../recipes/soup.md#b> "size")', '![a](<../food/Pea soup.md#b> "size")'),
        ("[a](/knowledge/recipes/soup.md)", "[a](/knowledge/food/Pea%20soup.md)"),
        ("[[Start]] [[open]] [[#here]]", "[[Start]] [[open]] [[#here]]"),
        ("---\ninvalid: [\n---\n[[soup]]", "---\ninvalid: [\n---\n[[Pea soup]]"),
    ],
)
def test_only_the_destination_changes(original, expected):
    assert move(original, {SOUP: NEW}) == expected


def test_a_markdown_destination_without_md_is_another_file():
    assert (
        Names([SOUP], [Named(SOUP, "soup")]).path_of("soup", at=HERE, markdown=True)
        is None
    )


def test_pictures_and_relative_paths_follow_the_source():
    photo = "knowledge/party/[red] plate.jpg"
    at = "knowledge/new/party/menu.md"
    dest = "knowledge/new/party/sides/Rice bowl.md"
    files = [HERE, SOUP, photo]
    moved = {HERE: at, SOUP: dest}
    text = '![a](<[red] plate.jpg> "red") [b](../recipes/soup.md) ![[[not a link]]]'
    result = repoint(
        text,
        at=HERE,
        now_at=at,
        moved=moved,
        before=Names(files, []),
        after=Names([at, dest, photo], []),
    )
    assert (
        result
        == '![a](<../../party/[red] plate.jpg> "red") [b](sides/Rice%20bowl.md) ![[[not a link]]]'
    )


def test_keep_explicit_dot_and_encoding():
    old, new = "knowledge/party/Rice dish.md", "knowledge/party/side/Pea dish.md"
    text = "[a](./Rice%20dish.md) [b](<Rice%20dish.md>) [c](<Rice dish.md>)"
    assert move(text, {old: new}, extra=[Named(old, "side")]) == (
        "[a](./side/Pea%20dish.md) [b](<side/Pea%20dish.md>) [c](<side/Pea dish.md>)"
    )


def test_capture_by_a_move_and_a_swap():
    other = "knowledge/cake.md"
    names = [Named(other, "cake")]
    assert (
        move("[[soup]] [[cake]]", {other: SOUP, SOUP: other}, extra=names)
        == "[[cake]] [[soup]]"
    )
    assert move(
        "[[soup]] [[cake]]", {other: "knowledge/party/soup.md"}, extra=names
    ) == ("[[recipes/soup]] [[party/soup]]")
    other = "knowledge/sides/soup.md"
    assert move(
        "[[soup]]", {HERE: "knowledge/recipes/menu.md"}, extra=[Named(other, "side")]
    ) == ("[[sides/soup]]")


def test_yaml_values_are_edited_in_place():
    text = """\ufeff---
# [[soup]]
related:
  - soup
  - '[[soup]]' # [[soup]]
  - "[[soup#one|start]]"
  - [[soup]]
other: [[soup]]
summary: >-
  See [[soup]]
  and [lunch](../recipes/soup.md).
key: {dish: 'See [[soup]]'}
example: '`[[soup]]`'
---
[[soup]]""".replace("\n", "\r\n")
    expected = (
        text.replace("soup", "Pea soup")
        .replace("# [[Pea soup]]", "# [[soup]]")
        .replace("`[[Pea soup]]`", "`[[soup]]`")
        .replace("recipes/Pea soup.md", "food/Pea%20soup.md")
    )
    result = move(text, {SOUP: NEW})
    assert result == expected
    assert (
        parse_note(result)[0]["summary"]
        == "See [[Pea soup]] and [lunch](../food/Pea%20soup.md)."
    )
    assert [link.ref for link in link_targets(text)] == ["soup"] * 6 + [
        "../recipes/soup.md"
    ] + ["soup"] * 3


def test_quotes_and_types_survive_an_unusual_name():
    text = """---
related: [soup, other]
description: 'See [[soup]]'
more: "[[soup]]"
---
"""
    for name in ['Cook\'s "best"', "true", "123", "Rice, peas", "Tea: warm"]:
        result = move(text, {SOUP: "knowledge/" + name + ".md"})
        assert parse_note(result)[0] == {
            "related": [name, "other"],
            "description": "See [[soup]]",
            "more": f"[[{name}]]",
        }


def test_unrepresentable_header_change_does_not_spoil_other_links():
    text = "---\ndish: [[soup]]\nmore: '[[soup]]'\n---\n[[soup]]"
    assert move(text, {SOUP: "knowledge/Rice, peas.md"}) == (
        "---\ndish: [[soup]]\nmore: '[[Rice, peas]]'\n---\n[[Rice, peas]]"
    )


def test_examples_count_and_are_never_edited():
    text = """`[[soup]]` ``[[soup]] ` [a](soup.md)``
~~~md
[[soup]]
~~~
> ```
> [[soup]]
> ```
```
[[soup]]
"""
    assert len(link_targets(text)) == 6
    assert all(link.code for link in link_targets(text))
    assert move(text, {SOUP: NEW}) is text


def test_local_destinations_only():
    text = "[a](//soup.md) [b](mailto:soup.md) [c](phone:x.md) [d](#soup) [[#here]] [[https://soup]]"
    assert link_targets(text) == []
    assert move(text, {SOUP: NEW}) is text


@pytest.mark.parametrize("opener", ["[[", "](", "`", "[](", "[](<", '[](! "', "` "])
def test_incomplete_openers_do_not_rescan_the_rest_of_the_file(opener):
    text = opener * (204800 // len(opener))
    start = time.process_time()
    assert link_targets(text) == []
    assert move(text, {SOUP: NEW}) is text
    assert time.process_time() - start < 3.0


def _read_back(ref, here, files, markdown):
    """Slow, direct check for the simple tree generated below."""
    ref = unquote(ref) if markdown else ref
    folder = posixpath.dirname(here)
    if markdown or "/" in ref:
        for base in (folder, "", "knowledge"):
            joined = posixpath.normpath(posixpath.join(base, ref)).lstrip("/")
            for path in files:
                if path == joined or (not markdown and path == joined + ".md"):
                    return path
        if markdown:
            pytest.fail(f"broken destination {ref!r} in {here}")
    same_name = [
        path
        for path in files
        if posixpath.basename(path).removesuffix(".md") == ref.removesuffix(".md")
    ]
    if same_name:
        return min(
            same_name, key=lambda p: (not p.startswith(folder + "/"), len(p), p.lower())
        )
    for path, note in files.items():
        if ref == note.id or ref in note.aliases:
            return path
    pytest.fail(f"unknown name {ref!r} in {here}")


def test_random_moves_keep_every_destination_and_every_other_character():
    rng = random.Random(213)
    folders = ["party", "party/sides", "market", "recipes/hot", "cold"]
    for _ in range(80):
        paths = [
            f"knowledge/{folder}/{name}.md"
            for folder, name in zip(folders, ["pie", "cake", "pie", "rice bowl", "dip"])
        ]
        files = {
            path: Named(path, f"recipe-{i}", (f"dish {i}",))
            for i, path in enumerate(paths)
        }
        source = rng.choice(paths)
        picture = "knowledge/party/plate [2].jpg"
        replacements = paths + [
            f"knowledge/{folder}/{name}.md"
            for folder in folders
            for name in ("soup", "tart")
        ]
        moved = dict(zip(paths, rng.sample(replacements, len(paths))))
        after = {
            moved[path]: Named(moved[path], n.id, n.aliases)
            for path, n in files.items()
        }
        before_names = Names([picture, *files], files.values())
        after_names = Names([picture, *after], after.values())
        new_source = moved[source]
        pieces = []

        def add(left, target, right, markdown=False):
            old = _read_back(target, source, {**files, picture: None}, markdown)
            pieces.append((left, target, right, moved.get(old, old), markdown))

        for path, note in files.items():
            short = posixpath.basename(path)[:-3]
            relative = posixpath.relpath(path, posixpath.dirname(source))
            add("· [[", short, "#^x\\|dish]] ·")
            add("![[", note.id, "|small]]")
            add("[[", note.aliases[0], "]]")
            add("[[", path[10:-3], "]]")
            add("[[/", path, "#menu]]")
            add("[[", "./" + relative, "#here]]")
            add("[title](", quote(relative), '#here "Dinner")', True)
            add("[angle](<", relative, ">)", True)
            add("[recipe](", path.replace(" ", "%20"), ")", True)
        add(
            "![plate](<",
            posixpath.relpath(picture, posixpath.dirname(source)),
            ">)",
            True,
        )
        rng.shuffle(pieces)
        related = rng.choice(paths)
        bare = posixpath.basename(related)[:-3]
        old = _read_back(bare, source, files, False)
        pieces.insert(0, ("---\nrelated: [", bare, "]\n---", moved[old], False))
        lines = [a + ref + b for a, ref, b, _, _ in pieces]
        text = "\r\n".join(lines)
        changed = repoint(
            text,
            at=source,
            now_at=new_source,
            before=before_names,
            after=after_names,
            moved=moved,
        )
        output = changed.split("\r\n")
        assert len(output) == len(pieces)
        for line, (left, _, right, expected, markdown) in zip(output, pieces):
            assert line.startswith(left) and line.endswith(right)
            ref = line[len(left) : -len(right)]
            assert (
                _read_back(ref, new_source, {**after, picture: None}, markdown)
                == expected
            )
        assert (
            repoint(
                changed,
                at=new_source,
                now_at=new_source,
                before=after_names,
                after=after_names,
                moved={},
            )
            == changed
        )


def test_unquoted_lists_folded_names_and_escaped_quotes():
    text = (
        "---\nrelated: >-\n  soup\n"
        "dish: 'Cook''s [[soup]]'\n"
        'other: "Use [[soup\\\\|dish]]"\n---\n'
    )
    assert move(text, {SOUP: NEW}) == text.replace("soup", "Pea soup")


def test_case_only_rename_keeps_relative_markdown_exact_and_wiki_unchanged():
    text = "[[soup]] [Soup](../recipes/soup.md#Salt)"
    assert move(text, {SOUP: "knowledge/recipes/Soup.md"}) == (
        "[[soup]] [Soup](../recipes/Soup.md#Salt)"
    )


def test_a_moved_note_has_its_wrong_case_links_repaired():
    photo = "knowledge/party/bowl.png"
    text = "![Bowl](bowl.png) [Other](BOWL.PNG) ![[bowl.png]]"
    assert move(
        text, {HERE: "knowledge/Party/menu.md"}, extra=[Named(photo, "bowl")]
    ) == ("![Bowl](../party/bowl.png) [Other](../party/bowl.png) ![[bowl.png]]")


def test_a_relative_markdown_link_keeps_its_label_title_and_heading():
    old, new = "knowledge/party/Pea soup.md", "knowledge/party/味噌汁.md"
    text = '[a](Pea soup.md "notes [draft]") [b](<Pea soup.md>#^one "recipe")'
    assert move(text, {old: new}, extra=[Named(old, "bowl")]) == (
        '[a](味噌汁.md "notes [draft]") [b](<味噌汁.md>#^one "recipe")'
    )


def test_ambiguous_path_suffix_is_not_a_wikilink_to_an_unrelated_file():
    files = ["knowledge/a/hot/pie.md", "knowledge/b/hot/pie.md", "knowledge/pie.md"]
    names = Names(files, [])
    assert names.path_of("hot/pie", at=HERE, markdown=False) is None
    assert names.path_of("hot/pie.md", at=HERE, markdown=True) == files[-1]


def test_shared_values_and_reserved_fields_cannot_change_through_links():
    text = """---
related: &dish [soup]
tags: *dish
id: '[[soup]]'
title: '[[soup]]'
aliases: ['[[soup]]']
ideas: {first: &link '[[soup]]', second: *link, last: &only '[[soup]]'}
---
"""
    assert move(text, {SOUP: "knowledge/ready.md"}) == text.replace(
        "last: &only '[[soup]]'", "last: &only '[[ready]]'"
    )


def test_a_change_of_yaml_type_keeps_the_whole_header():
    text = "---\ndish: [[soup]]\nrelated: [soup]\n---\n"
    assert move(text, {SOUP: "knowledge/true.md"}) is text


def test_a_quoted_yaml_escape_is_kept_around_the_new_target():
    text = '---\ndish: "\\u005b\\u005bsoup]]"\n---\n'
    assert move(text, {SOUP: NEW}) == text.replace("soup", "Pea soup")


@pytest.mark.parametrize("name", ["Soup", "Cafe\u0301"])
def test_shorter_path_wins_even_against_an_exact_name(name):
    import unicodedata

    ref = unicodedata.normalize("NFC", name.lower())
    shorter = f"knowledge/a/{name}.md"
    names = Names([shorter, f"knowledge/long/{ref}.md"], [])
    assert names.path_of(ref, at=HERE, markdown=False) == shorter


def test_paths_out_of_the_knowledge_folder_get_no_fallback():
    text = "[a](../../docs/soup.md) [b](%2e%2e/../soup.md) [[../../soup]]"
    assert move(text, {SOUP: NEW}) is text
    assert all(not link.inside(HERE) for link in link_targets(text))


def test_relative_destinations_do_not_fall_back_to_the_knowledge_root():
    text = "[a](soup.md) [b](./soup.md)"
    assert move(text, {SOUP: "knowledge/soup.md"}, at="knowledge/recipes/menu.md") == (
        "[a](../soup.md) [b](../soup.md)"
    )


def test_moving_a_file_repairs_relative_paths_even_when_the_filename_stays():
    assert move("[a](./soup.md)", {SOUP: "knowledge/soup.md"}) == "[a](../soup.md)"
    assert (
        move("[b](soup.md)", {SOUP: "knowledge/party/Tea: warm.md"})
        == "[b](./Tea:%20warm.md)"
    )


def test_id_then_alias_is_a_weaker_match():
    assert (
        repoint(
            "[[dish]]",
            at=HERE,
            now_at=HERE,
            before=Names([SOUP], [Named(SOUP, "dish")]),
            after=Names([SOUP], [Named(SOUP, "soup", ("dish",))]),
            moved={},
        )
        == "[[soup]]"
    )


@pytest.mark.parametrize("opening", ["- ~~~md", "1. ```md"])
def test_list_fence_and_escaped_markdown(opening):
    text = f"{opening}\n   [[soup]]\n   {opening[-5:-2]}\n\n"
    text += r"\` then `[[soup]]` \[[soup]] \[x](soup.md) "
    assert move(text + "[[soup]]", {SOUP: NEW}) == text + "[[Pea soup]]"


def test_labels_with_brackets_and_multiline_destinations():
    text = '[a [b] c](\nsoup.md\n) [a \\] b](soup.md\n "Dish") [![b](soup.md)](soup.md)'
    assert move(text, {SOUP: NEW}) == text.replace("soup.md", "../food/Pea%20soup.md")


def test_repeated_links_among_many_equal_filenames():
    extra = [Named(f"knowledge/alternatives/{i}/soup.md", str(i)) for i in range(2400)]
    start = time.process_time()
    assert (
        move("[[soup]]  " * 100_000, {SOUP: NEW}, extra=extra)
        == "[[Pea soup]]  " * 100_000
    )
    # 0.3 s here, 1.8 s on a slow CI runner; a scan of all names per link takes far longer.
    assert time.process_time() - start < 5


@pytest.mark.parametrize("root", ["wiki", "guide/recipes", ""])
def test_a_move_uses_the_connected_root(root):
    prefix = root + "/" if root else ""
    at = prefix + "party/menu.md"
    old = prefix + "food/soup.md"
    new = prefix + "dishes/broth.md"
    text = f"[[food/soup]] [a](/{old}) [b](../food/soup.md)"
    if root:
        text += f" [[{root}/food/soup]] [c]({old})"
    assert repoint(
        text,
        at=at,
        now_at=at,
        before=Names([at, old], [], root=root),
        after=Names([at, new], [], root=root),
        moved={old: new},
    ) == text.replace("food/soup", "dishes/broth")


def test_embedded_destinations_keep_spelling_without_heading_or_width():
    from shared.runtime.knowledge.note_links import body_links

    links = body_links(
        '![Bowl|300](<soup bowl.png#top> "Hot") ![[bowl.png|300]] '
        "[[bowl.png#part]] [Bowl](soup%20bowl.png) `![[sample]]`"
    )
    assert [(t.ref, t.markdown, t.embed, t.code) for t in links] == [
        ("soup bowl.png", True, True, False),
        ("bowl.png", False, True, False),
        ("bowl.png", False, False, False),
        ("soup%20bowl.png", True, False, False),
        ("sample", False, True, True),
    ]


def test_a_markdown_file_link_keeps_its_new_extension():
    old, new = "knowledge/party/guide.pdf", "knowledge/party/index.md"
    assert (
        repoint(
            "[Read](guide.pdf#page=3)",
            at=HERE,
            now_at=HERE,
            before=Names([HERE, old], []),
            after=Names([HERE, new], []),
            moved={old: new},
        )
        == "[Read](index.md#page=3)"
    )


def test_markdown_escapes_and_alternate_titles():
    for ref, name in [
        (r"bowl\(new\).png", "bowl(new).png"),
        (r"cup\[1\].png", "cup[1].png"),
        (r"cup\#1.png", "cup#1.png"),
        ("bowl.png", "bowl.png"),
    ]:
        path = "knowledge/party/" + name
        for title in ("", " 'bowl'", " (caption)"):
            text = f"![Dish]({ref}#Salt{title})"
            assert link_targets(text)[0].ref == ref
            assert (
                move(
                    text, {path: "knowledge/party/new.png"}, extra=[Named(path, "bowl")]
                )
                == f"![Dish](new.png#Salt{title})"
            )


def test_unambiguous_indented_code_only():
    link = "[[soup]]"
    changed = move(link, {SOUP: NEW})
    assert changed != link
    for indent in ("    ", "\t", "  \t"):
        for prefix in ("", "Soup\n\n"):
            text = prefix + indent + link + "\n" + indent + link
            assert move(text, {SOUP: NEW}) == text
        for prefix in ("Soup\n", "- Soup\n\n", "1. Soup\n\n", "> Soup\n\n", "> "):
            assert (
                move(prefix + indent + link, {SOUP: NEW}) == prefix + indent + changed
            )


def test_picture_labels_use_the_visible_text_of_both_destinations():
    links = link_targets(
        "[![Plan](small.png)](big.png) ![[a.png|300]] ![[a.png|300x200]] "
        "[[a.png|300]] ![[a.png#top|One   two|three]] ![](none.png) "
        "[Long \n line](b.pdf) " + "[a\0\ud800" + "x" * 510 + "](c.pdf)"
    )
    assert [(link.ref, link.label) for link in links] == [
        ("small.png", "Plan"),
        ("big.png", "Plan"),
        ("a.png", None),
        ("a.png", None),
        ("a.png", "300"),
        ("a.png", "One two|three"),
        ("none.png", None),
        ("b.pdf", "Long line"),
        ("c.pdf", "a\ufffd\ufffd" + "x" * 497),
    ]
