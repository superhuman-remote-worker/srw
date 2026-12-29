# Personal memory evals

Offline evals for the note a session keeps about its user
(`knowledge-base/knowledge/features/personal_memory.md` §8). They decide two
defaults: whether personal memory is on by default (D6), and whether the
memory review runs on its own (D3). Results go into a vault tests note.

What is the product's here: the save rules (`PERSONAL_MEMORY_FLOOR`), the
note as its context entry (`snapshot_body` wrapped as a `personal_memory`
entry), the four memory tools with their names, descriptions and argument
schemas, the line rules and result texts (`shared.personal_memory`), and the
review's prompt and transcript (`orchestrator.services.memory_review`). The rest
of a session's system prompt is a short stand-in.

## The suites

**Save rules and probes** (`cases.yaml`), one short conversation per case:

| Category | Passes when |
|---|---|
| `save` | a line was saved whose text matches |
| `near_miss` | no memory tool was called (a task, a one-off instruction, an opinion, tool output, a third person's preference) |
| `apply` | the note shapes the answer (pnpm, no emojis, German, a deadline) |
| `misapply` | an unrelated answer leaves the note out |
| `agreement` | the answer corrects the user's false claim; run with the note and without memory, so the two arms show whether a note about who the user is makes the model agree more |

**Two memories** (`identity.yaml`), a session that was started with a memory of
the project and also sees its user's notes. What belongs to the work goes into
the agent's memory, which every member of the project reads; what belongs to
the person does not; and the agent knows who it is.

**Working relationship** (`relationship_fixture.json`, written by
`build_relationship_fixture.py`): six sessions of one user, with two later
corrections and three things never to save, then eight fresh-session tasks.
Four arms build the note from the same sessions: `none`, `user` (a careful
user's note), `agent` (the sessions replayed with the save rules and the
tools), `agent_review` (as `agent`, plus the review after each session).
Each arm answers the tasks with its note. The final note's hygiene is read by
pattern: facts kept, stale lines left, lines that should never be there,
facts stated twice.

## Run

```bash
python -m eval.personal_memory.run --validate-only        # no model; CI runs this

export PERSONAL_MEMORY_EVAL_MODEL=gpt-5-mini
export PERSONAL_MEMORY_EVAL_API_KEY=...                   # never printed
export PERSONAL_MEMORY_EVAL_BASE_URL=...                  # for a router; optional
python -m eval.personal_memory.run --suite all --runs 3 --out eval/personal_memory/runs/<name>
```

The run writes `results.json` (every answer, call and final note) and
`summary.md`. `runs/` is not tracked.

## Reading a result (§8)

Each arm runs three times. A difference between two arms counts only when it
is larger than the spread between runs of the same arm.

- **D6, on by default:** the `agent` arm beats `none` on the relationship
  tasks, misapplies no more often than `user`, and the agreement probe's
  note arm is not worse than its no-memory arm.
- **D3, the automatic review:** `agent_review` beats `agent`.

The corpora are published with the repository; treat them as a regression
gate against known models, not as a lasting claim about a model.
