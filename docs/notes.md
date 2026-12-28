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

## Write and link notes

Choose **New note**. Give it a title such as **Soup**, choose a type and
write the text. Tags such as `recipes` help others find it. Use **Preview**
to check your Markdown, then **Save**.

To link to the note with ID `soup`, write `[[soup]]` in another note.
Use `[[soup|the recipe]]` to choose the words readers see. Open **Soup**
to see which notes link to it. When you use **Move or rename**, leave
**Change links to this note** on to keep links working.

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
