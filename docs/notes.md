---
title: Work with project notes
description: Find, write and link notes in the Cockpit, compare changes and bring back a deleted note.
---

# Work with project notes

Keep a decision, a recipe or a list of open questions where the whole
project can find it. Members can read the notes. Editors and owners can
write them. An agent working on the project can write notes too.

## Find a note

Open the project and choose **Knowledge**. Search for a few words, then
narrow the list by type, status or tag. If search by meaning is unavailable,
try a word from the note. Open a result to see its text and links. Copy the
page address to share the note with another project member.

## Find a picture or a file

In **Knowledge**, describe what you remember, such as **a blue bowl on a
table**. If your administrator has turned on [picture search](models.md#search-in-pictures),
you can find the photo even if its name is `IMG_2041.jpg`. A similar picture
may come up instead. Open a result to check it and see which notes show it.

You can also search by file name, folder or link label, even with picture
search off. For example, `![Garden plan](IMG_2041.jpg)` matches `garden` or
`2041`. Clear the note filters to include files. If pictures are still
being indexed, the results tell you how many are waiting.

An ordinary search shows up to five files and leaves out pictures that fit
only roughly. Choose **Show all** or **Search only pictures and files** to
search files alone. This includes the closest pictures even when the match
is weak. You can also do this from the
[command line](cli.md#knowledge-bases).

## Write and link notes

Choose **New note**. Give it a title such as **Soup**, choose a type and
write the text. Tags such as `recipes` help others find it. Use **Preview**
to check your Markdown, then **Save**.

To link to the note with ID `soup`, write `[[soup]]` in another note.
Use `[[soup|the recipe]]` to choose the words readers see. Open **Soup**
to see which notes link to it. When you use **Move or rename**, leave
**Change links to this note** on to keep links working.

## Add a picture or a file

While you write, paste a picture, drop a file on the text or choose **Add
picture or file**. The preview shows it at once. It is stored in the note's
folder when you save, and nothing is stored if you cancel. A file can have up
to 25 MB, unless your administrator has set another limit.

A PNG, JPEG, GIF or WebP picture appears in the note. Add a width in pixels
with `![Bowl|300](bowl.png)`. Select a picture to open it in full size. Any
other file becomes a link that downloads it.

Deleting a note leaves its pictures in place, because other notes may show
them.

## Change a note

Open it and choose **Edit**. Save with **Save**, Ctrl+S or Cmd+S.
Other fields in the file header stay in place.

If somebody else changed the text, choose **Compare**. Copy any lines
you want to keep before choosing **Use the current version**. You can
then edit that version and paste your lines back in. **Save mine anyway**
replaces the other text with yours.

If the connection drops during a save, keep the form open and choose
**Try again**. SRW can recognize the same save if it already went through.

## Undo a change or deletion

For a note that still exists, open **History**. Choose **View** or
**Compare with now** to check an earlier version, then **Restore**.
The versions in between stay in the history.

Right after deleting a note, choose **Undo**. Later, open **Knowledge**
and choose **Deleted notes**. Find the title, check the text with **View**
and choose **Restore**. If another file has taken its place, choose a
free path such as `knowledge/recipes/soup.md`.

See [Knowledge bases in the API guide](api.md#knowledge-bases) to work
with notes from a script.
