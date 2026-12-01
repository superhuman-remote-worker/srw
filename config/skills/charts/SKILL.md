---
name: charts
description: Use when numbers should be shown as a chart, graph or plot. A chart for the Canvas is one `set_canvas` call with this skill's page template and the data (template and data); the page fits the pane, follows the theme and shows values on hover. A chart for a report, a slide or a Word file is drawn with matplotlib in the house style (SVG for PDF and HTML, PNG for Word and PowerPoint). Pick the chart from the question and make the point the reader should see stand out. For the analysis behind the numbers see `data-analysis`; for putting the chart into a document see `pdf-report`, `document` or `slides`.
without_shell: a chart for the Canvas is one set_canvas call with template 'skills/charts/templates/chart.html' and the data
display_name: Charts
icon: bar_chart
color: "#89b4fa"
tags:
  - charts
  - data
  - visualization
  - design
---

# Charts

A chart exists to make one comparison obvious. Decide what the reader should
see first, then pick the form that shows exactly that and strip the rest.

There are two ways to draw one:

- **On the Canvas** (in a Session that has the Canvas tools): one `set_canvas`
  call fills this skill's page template with your data. No shell, no file to
  write first.
- **In a document** (a PDF report, slides, a Word file) or as a PNG file:
  matplotlib in the house style, with the helpers in `skills/charts/scripts/`.
  That needs a shell.

## Pick the chart

Write the message as a sentence first: "Weekday lunch fell by a quarter from
June." It becomes the title. Then pick the form from the question:

| the question | the chart |
|---|---|
| how does it change over time | line (many points) or columns (≤ 15 periods) |
| which is bigger, ranking | bars, sorted (horizontal bars in a document) |
| part of a whole | one stacked bar or a sorted bar chart; a pie only for 2–3 parts |
| how values spread | histogram or box plot (document route) |
| does A move with B | scatter, with the outliers named (document route, or a hand-written page) |
| plan vs actual, this year vs last | paired bars or two lines, the reference receding |

No 3D, no donuts with ten slices, no second y-axis (two charts read better).
A handful of values someone wants to look up is a small table in the answer,
not a chart.

## On the Canvas: one call

In a Session with the Canvas, answer in words first (the conclusion and the
key number), then call `set_canvas` in the same reply, then say in one short
sentence that the chart is on the Canvas. Don't repeat its values in the text.

```text
set_canvas(source_type="workspace_file",
           path="output/charts/weekday-lunch.html",
           template="skills/charts/templates/chart.html",
           data={"title": "Weekday lunch fell by a quarter from June",
                 "summary": "37.6 covers per day before June, 27.9 after (−25.7 %).",
                 "kind": "bar",
                 "x": ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug"],
                 "series": [{"name": "Lunch",
                             "values": [38.1, 37.2, 37.9, 38.4, 36.5, 29.0, 27.1, 26.8]}],
                 "highlight_x": ["Jun", "Jul", "Aug"],
                 "unit": "covers per day",
                 "locale": "de-DE",
                 "source": "POS export, weekdays"})
```

`set_canvas` copies the template to `path`, writes the data into the page and
shows it. The page is a 16:9 card that the Canvas scales to fit, like a slide
on a shared screen: the title, your summary, the chart and the source, with the
numbers one click away (Chart | Table). On a pane too small for the card it
reflows to the pane instead. It follows the Cockpit's light or dark theme,
shows the values on hover and by keyboard, and loads nothing from the network.

The data fields (`skills/charts/templates/chart.schema.json` has them all):

- `title` (required): the message as a sentence. `summary`: one or two
  sentences under the title, the takeaway and the numbers it rests on. Give it
  every time, and `source` too: they make the chart a page the user can read
  on its own.
- `kind` (required): `line`, `bar`, `area` or `table`. `stacked: true` stacks
  bar or area series (parts of a total).
- `x` (required): the categories or dates in order. With `x_kind: "date"` give
  ISO dates (`2026-06`, `2026-06-01`) and the page formats them; daily or
  weekly dates then get one axis label per month.
- `series` (required): `[{"name": ..., "values": [...]}]`, one number per x
  value, `null` where there is none. `highlight: true` on the series that
  carries the message makes the others recede.
- `highlight_x`: x values to stand out (bars in the highlight colour, a band
  behind lines).
- `unit` ("covers per day", "€ thousand"), `locale` (the conversation's
  language, e.g. `de-DE`), `source` (where the numbers come from).

Rules for the call:

- One page per chart, one stable path per title under `output/charts/`
  (`output/charts/<short-name>.html`).
- To change the chart ("make it a line chart", new numbers), call `set_canvas`
  again with the same `path` and the new `data`, without `template`: one call.
- `set_canvas` writes only pages it drew itself. If the user changed the page,
  it refuses; draw the new chart under a new path.
- If `set_canvas` answers with errors in the data, fix those fields and call it
  again. Aggregate large data first (totals per day or month): a page holds
  at most 2 MB.
- If the Canvas shows something the user is working on (a file, an app, the
  browser), don't replace it: offer the chart in one sentence instead.

**A form the template lacks** (a scatter, a funnel, a diagram): write one
self-contained `.html` page with inline SVG and an inline script, the data in
the page, the same colours, no external files, and present it with
`set_canvas(..., renderer="html-interactive")`. The Canvas has no network, so
a script or font from a CDN will not load.

## In a document or as a PNG: matplotlib

The workspace has matplotlib, pandas and the fonts the house style uses; the
style file and helpers are in `skills/charts/`. These steps run scripts, so
they need a shell. Without one (a virtual workspace), say so and offer the
Canvas chart or the HTML page instead, or a workspace with a shell.

1. **Draw it in the house style:**

   ```python
   import sys; sys.path.insert(0, "skills/charts/scripts")
   import chartkit as ck
   ck.use()                                   # style file + headless backend
   fig, ax = ck.plt.subplots()                # 7 x 3.6 in by default
   bars = ax.bar(months, covers, color=ck.highlight(months, {"Jun", "Jul", "Aug"}))
   ck.label_bars(ax, bars)                    # values on the bars
   ax.set_title("Weekday lunch fell by a quarter from June")
   ax.set_ylabel("covers per day")
   ax.yaxis.set_major_formatter(ck.number_format("de"))   # 1.234 for German readers
   ck.save(fig, "work/charts/lunch_covers")   # .svg and .png, then layout warnings
   ```

   Without the helpers: `plt.style.use("skills/charts/assets/srw.mplstyle")`
   and `fig.savefig("x.svg")` / `fig.savefig("x.png")` do the same.
2. **Read what `ck.save` printed.** It checks the layout for you: overlapping
   tick or value labels, text cut off, a missing title. Fix every `WARNING`
   line and save again. A chart that goes into a PDF or a deck needs no look
   of its own when `save` printed "no layout warnings": the page look of
   `pdf-report` or `slides` covers it.
3. **A chart delivered on its own** (a PNG the user asked for): your first
   render usually has a few real issues. Look once (`read_file` the PNG): can
   you read every label at the size it will be shown, does the highlighted
   part catch the eye first? Fix what is wrong, save again, look only at what
   you changed, and deliver.
4. **Use the right file:** the SVG inside a PDF or HTML page (sharp, small,
   text stays text); the PNG for Word, PowerPoint and a PNG the user asked
   for.

## Rules that make charts look deliberate

- Highlight, don't decorate. The one thing that matters gets the accent or
  highlight colour; context recedes (`ck.COLORS["context"]`, or
  `highlight`/`highlight_x` on the Canvas).
- Label directly. Values on bars, names at the end of lines
  (`ck.label_line_ends(ax)`; the Canvas page does both), and drop the legend
  when there are four series or fewer.
- Bars start at zero. Lines may start elsewhere; say so in the axis.
- Units on the axis label or in the title ("covers per day", "€ thousand").
- Sort categories by value unless they have a natural order (months, sizes).
- Format numbers for the reader: `ck.number_format("de")` gives `1.234`,
  `"en"` gives `1,234`; on the Canvas, `locale` does it.
- One chart, one message. Two messages are two charts.
- Same colour for the same thing across every chart in one deliverable.
- Size for the destination: 7 × 3.6 in for a report column; for a slide
  `ck.use(scale=1.6)` and `ck.plt.subplots(figsize=(11, 5.5))`, so the axis
  labels stay readable from the back of the room.

## Don't

- Don't plot numbers you have not checked (see `data-analysis`).
- Don't let matplotlib defaults through: the default blue cycle, a boxed
  legend, gridlines on both axes and rotated date labels all look generated.
- Don't truncate a bar axis to exaggerate a difference.
- Don't put a PNG on the Canvas when the template can draw the chart: the page
  fits the pane, follows the theme and shows the values.
