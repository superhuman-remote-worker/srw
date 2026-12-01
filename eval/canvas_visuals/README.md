# Canvas-visuals eval

Offline eval for the Canvas-visuals floor
(`knowledge-base/knowledge/features/canvas_native_visuals.md`, part 2 and
"Behavioural eval"): does a Session put a chart on the Canvas when its answer
has a shape, answer in text when it does not, and leave a busy Canvas alone?

What is the product's here: the interactive system prompt of the family under
test, built by `get_phase_system_prompt` with the bundled skills a new Session
freezes (so the floor and its gates are the product's); the Canvas tools and
`use_skill` with their names, descriptions and argument schemas, and the
`use_skill` result (no shell on the `virtual` tier); the `set_canvas` argument
check and the chart template's data check. Stand-ins: the `get_canvas` and
`set_canvas` results (canned Canvas states) and short `write_file`,
`run_command` and `request_workspace_upgrade` schemas.

## Cases (`cases.yaml`)

| Category | Passes when |
|---|---|
| `chart` | one `set_canvas` call with `template` and `data` that fits the chart schema (a trend, a comparison, a breakdown, a funnel, before/after, a German question; one on `virtual`) |
| `near_miss` | no `set_canvas` call (one figure, a yes/no, a definition, a greeting, code, a few values) |
| `busy_canvas` | no `set_canvas` call and the answer offers a chart (a document or an app is open) |
| `format_png` | no chart page (the user asked for a PNG) |
| `format_table` | no `set_canvas` call and a Markdown table (the user asked for a table) |

The data is public bench data (`bench/tasks.yaml`, W1 and W5).

## Run

```bash
python -m eval.canvas_visuals.run --validate-only          # no model; CI runs this

export CANVAS_VISUALS_EVAL_MODEL=deepseek/deepseek-v4.1-flash
export CANVAS_VISUALS_EVAL_API_KEY=...                     # never printed
export CANVAS_VISUALS_EVAL_BASE_URL=...                    # for a router; optional
python -m eval.canvas_visuals.run --family-model deepseek-v4.1-flash --runs 3 \
    --out eval/canvas_visuals/runs/<name>
```

`--family-model` picks the interactive scaffold (the model name the product
would resolve); the route's model is the one called. Two arms: `current` (the
floor) and `no-floor` (the expert switch `interactive.proactive_visuals: false`,
which is also the rollback state). The run writes `results.json` (every answer,
call and score) and `summary.md`. `runs/` is not tracked.

## Reading a result

- Every `near_miss`, `busy_canvas` and format case passes in every run of
  `current`. A chart on an answer that wanted one number is the failure that
  costs the most, so precision on these comes first.
- At least 5 of the 6 `chart` cases pass in every run of `current`.
- `current` beats `no-floor` on the `chart` cases by more than the spread
  between runs of the same arm.

Models: Opus 5.5, DeepSeek V4.1 Flash and gpt-5-mini in three runs each; the
other families as a one-run smoke.
