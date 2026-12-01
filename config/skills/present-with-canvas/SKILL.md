---
name: present-with-canvas
description: Present or collaboratively edit a substantial visual artifact, document, image, static HTML prototype, chart page (see `charts`), or other workspace file on the user's shared Canvas when seeing or working with it is more useful than reading it inline in chat.
---

# Present With Canvas

Use Canvas as a stage for an artifact, not as a second artifact store. Keep the
source in `output/` or its existing project location and present that file.

## Decide Whether to Present

Present substantial content that benefits from inspection, visual layout, or
continued collaboration. Examples include reports, Markdown with math, code or
text documents, generated images, and self-contained static HTML prototypes.

Keep short answers, tiny snippets, progress updates, and content that reads
better inline in chat out of Canvas.

## Present a File

1. Call `get_canvas` before replacing an existing presentation.
2. Create or update the real workspace artifact. Reuse an existing project file
   or a stable path under `output/`; do not copy it into a Canvas-only folder.
3. Verify that the file exists and contains the intended final bytes.
4. Call `set_canvas` with `source_type="workspace_file"`, its workspace-relative
   path, a useful title when the filename is unclear, and the narrowest suitable
   renderer. Prefer `auto` when detection is unambiguous. Set `editable=true`
   only when the user should collaborate directly on a supported text,
   Markdown, code, LaTeX, or strict-static-HTML source. Leave it false for
   finished/read-only artifacts and all images.
5. For a standalone raster image source, supply concise, meaningful tool-level
   `alt_text`. Give images embedded in Markdown their own inline alt text.
6. Tell the user what is on the stage and what feedback would be useful.

For strict static HTML, use `renderer="html"` or `auto` and make one script-free
document with simple, bounded inline styles. Style blocks, animations, filters,
scripts, forms, and embedded or external resources are removed. Do not embed
images or fonts, including data URLs, and do not use relative resources because
the strict renderer never resolves sibling workspace files. Present a raster
image as its own Canvas source.

For a self-contained HTML mockup, visualization, widget, or small game that
needs style blocks or inline JavaScript, explicitly choose
`renderer="html-interactive"`. This mode preserves the document's HTML, CSS, and
inline scripts inside an opaque-origin sandbox. It has no network access, forms,
popups, storage, parent-page access, or external/relative resources, so inline
every required CSS, script, image, and font. `auto` never selects this mode;
with `auto`, a page that has its own scripts, styles, or SVG is refused with a
request to name `html-interactive` or `html`. Keep the file bounded and
self-contained, and do not describe it as a live workspace application.

Lay a page out like a page of a report, because the Canvas is a screen you
share with the user: a heading that states the point, one or two sentences that
explain it, the visual, then the details (a table, notes, the source). Keep the
content in one centred column about as wide as a printed page
(`max-width: 960px; margin: 0 auto`), so a wide Canvas has no empty half, and
give a chart or diagram a height that fits the visible screen (for example
`height: min(60vh, 560px)`), so the heading and the visual are seen together.
Use relative widths: the Canvas can be a phone screen or a whole monitor.

For something meant to be seen whole, like a slide, a one-page summary or
infographic, or a dashboard, design the page at one fixed size and declare it
in its head: `<meta name="srw-canvas-stage" content="1280x720">` (a 16:9 slide;
`1123x794` is a landscape A4 page, `794x1123` a portrait one). The Canvas then
lays the page out at exactly that size and scales the whole page to fit,
centred, like a slide on a shared screen: nothing scrolls and nothing reflows,
whatever the Canvas's size. So place everything for that one size, fill it,
keep body text at 18 px or more at 1280 wide, and nothing may overflow the
stage. A deck can be one such page that shows one slide at a time, with its own
previous and next buttons and the arrow keys. A page that also lays itself out
at any size can say so (`content="960x540, fluid"`): on a pane too small to
read it scaled, it is then shown unscaled. Pages without the tag stay ordinary
scrolling pages.

For a chart, use the `charts` skill's page template instead of writing a page:
one `set_canvas` call with `template` and `data` writes it under
`output/charts/` and shows it.

When the mockup is for a real organization, place, or product, show its real
material instead of drawn stand-ins. Download its logo, a few key photos, and
the web fonts its own site already serves with the shell, downscale the photos
(for example to 1600 px wide JPEG at quality 75), and inline them as data URLs.
The document must stay under 2 MiB including the base64, which grows each file
by a third, so plan on three to five photos. Tell the user which images came
from their site.

Use only source types and fields present in the current `set_canvas` schema;
never guess app, port, browser, or routing fields that are not advertised.

## Show a Running Web App

The user cannot open an address on your workspace's loopback. When they should
try an app you run, and the `set_canvas` schema offers the `browser` source:
keep each server in its own named background shell tab, bound to `127.0.0.1`;
open the app with your browser tools and check the main flow yourself; then
call `set_canvas(source_type="browser", browser_id="current")` and tell the
user what to try. They choose **Take control** in the Canvas to drive it. On a
later turn, check the server tabs are still running before you rely on them.

## Refresh Without Losing User Work

Treat the workspace file as shared state. Before overwriting a file already on
Canvas, call `get_canvas` and re-read the current file immediately, even if you
read it earlier in the turn. Incorporate possible user changes instead of
assuming the bytes still match your last write. If the presentation is
editable, treat its current workspace bytes as user-owned input and preserve
them unless the user explicitly asks to discard them. After every material
update, call `set_canvas` again with the same path and editability choice to
publish a new source version.

`clear_canvas` removes only the presentation pointer. It does not delete the
file, so delete or stop underlying resources only when the user separately asks.

## Protect the Stage

- Never present secrets, tokens, credentials, private keys, environment files,
  internal addresses, or hidden operational data.
- Never imitate trusted browser or authentication chrome in untrusted content.
- Never turn a workspace path into an arbitrary URL or `localhost` pointer.
- If validation rejects a file or renderer, fix the artifact or choose a
  supported renderer; do not bypass the boundary.
