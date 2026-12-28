# Session memory: SRW next to Claude Code

Does a session know what earlier sessions learned, as well as Claude Code with
its memory folder does? Both sides run on the same model and start with the
same 47 invented notes about one invented person (`facts.py`, built into
`corpus.json` by `build_corpus.py`).

| Suite | Runs | Questions | Asks |
|---|---|---|---|
| Reading | `read_side.py` | `questions.yaml` | facts, facts deep in long notes, joins, stale and closed matters, rules |
| Hidden rules | `read_side.py --questions questions_hidden.yaml` | the same corpus | a note bears on the request, and the request does not sound like it |
| Writing | `write_side.py` | `teach.yaml` | twelve sessions in which the person mentions things, then probes in fresh sessions, then a look at what was stored |
| Writing, held out | `write_side.py --plan teach_hidden.yaml` | `teach_hidden.yaml` | the same with other things to learn; not for tuning |
| Long sessions | `write_side.py --plan teach_long.yaml --sessions 4` | `teach_long.yaml` | four sessions of sixteen messages, where what lasts comes up in passing |
| Long sessions, held out | `write_side.py --plan teach_long_hidden.yaml --sessions 3` | `teach_long_hidden.yaml` | the same with other things to learn; not for tuning |
| Resumed sessions (SRW only) | `resumed.py` | `resumed.yaml` | a session is open, another one changes the notes, the first one goes on |

`questions.yaml` is graded by patterns, the others by a model that reads the
answer against one sentence. Read the failed answers before you trust a number:
patterns and judges are wrong at times (the judge votes three times).

## Running it

The model comes from three variables: `SESSION_MEMORY_EVAL_BASE_URL` (OpenAI
style), `SESSION_MEMORY_EVAL_API_KEY` and `SESSION_MEMORY_EVAL_MODEL`.

**Claude Code** needs the `claude` command and an Anthropic-style endpoint in
front of the same model (`SESSION_MEMORY_EVAL_ANTHROPIC_URL`). It runs with a
configuration folder of its own and with file tools only.

    python read_side.py --arm claude-code --out runs/cc.jsonl
    python write_side.py --arm claude-code --out runs/cc-write.json

**SRW** runs real sessions on the local, disposable k3d cluster, through the
public API. A run makes one project, one expert and one token, and removes them
at the end. `--config` is the config of that expert:

    python read_side.py --arm srw --out runs/on.jsonl --workers 3
    python read_side.py --arm srw --out runs/off.jsonl --workers 3 \
        --config '{"knowledge_injection": {"index": false}}'
    python srw_live.py     # removes what a killed run left behind

A run keeps every answer it gets and asks only what is missing when it is
started again. `--grade-only` and `--judge-only` grade stored answers again.

`SESSION_MEMORY_EVAL_OWN_PERSON=1` gives the run a person of its own, for a
cluster with personal memory switched on; that person is locked at the end.

`SESSION_MEMORY_EVAL_AS=Anna` starts every session of a run with one memory of
the project, made for it. Compare with a run without: what the sessions learn
should not get worse when they have a memory next to the project's notes.

The cluster has to run this branch's agent image and orchestrator. More than
about six sessions at once wait for each other and only make the times worse.
