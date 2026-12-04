---
title: Reproducing a job
description: Download the run record of a job or a session, check its digest, and see what SRW recorded about how the work ran and what it could not record.
---

# Reproducing a job

Every job and every session has a **run record**: one JSON document that says
how the work ran. SRW builds it from facts it stored when it decided them: the
configuration, the software of each start, the connectors it delivered and
what the model received. Download it when you have to show later what produced
a result, for example in a report or a thesis, or to compare two runs.

The record does not run anything. It tells you what to match when you run the
work again: the settings, the software and the model inputs.

The fields are described in [Run record format](run-record-format.md).

## What the record holds

- **The configuration, as requested and as resolved.** What was asked for (the
  expert, the per-job settings, the task text, a Job manifest as its author
  wrote it) and the configuration SRW froze for the work. A change to a
  session's settings freezes a new generation of its configuration; the
  record lists every generation.
- **The orchestrator that rendered it.** Release, source revision and image
  digest of the orchestrator that turned the expert into that configuration,
  with its prompts and instruction files.
- **Each start.** A job starts when it is dispatched and again on each resume;
  a session starts at each attach and each stateless turn. For each start the
  record holds:
  - the agent's build and the image digest of every container of the agent pod
    and of the workspace pod, init containers included;
  - the orchestrator that delivered the start;
  - the workspace and its network;
  - the values the dispatcher added to the frozen configuration;
  - which model and endpoint served each model slot;
  - every connector as it was delivered: the name the agent saw, whether it
    was delivered, and why not.
- **The model inputs**, from the audit store: each distinct pair of system
  message and tool list the work sent, how many calls sent it, the model the
  provider said answered, and how many calls failed or were rejected.
- **What SRW does not know**, in a list called `not_recorded`.

## What it cannot hold

Some facts are outside SRW, and some SRW did not record. Every record names
them in `not_recorded`, with a reason:

- **The contents of a connector's store**: the database rows, files or
  repository state the agent read. The record says which connector was
  delivered, not what was in it.
- **Model weights and provider-side state.** A provider can change a model
  behind the same name. The record keeps the model names the provider
  returned with its answers.
- **Which MCP server answered** behind an MCP connector.
- **Starts from before run records.** Work created before the installation
  began to record starts says `earlier_starts: unknown`.
- **Configuration override rows** an admin set, on a start that had no frozen
  configuration (a `flat` delivery).
- **The image digest of a VM disk** imported from a registry tag or a golden
  disk.
- **Tool lists** of session and subagent model calls archived by an agent of
  an older release, and request parameters on transports that do not report
  them.
- **Any part a start could not capture**, with the error.

## One document for every reader

Everyone who can read the job gets the same bytes: its owner, project members,
admins, and tokens with the `jobs:read` scope. Nothing is hidden from one
reader and shown to another, so nothing that can carry a credential goes in:

- Keys named like credentials (`api_key`, `password`, `token`, `secret` and
  similar) are removed, and so are pinned certificates.
- A URL loses its user name, password, query and fragment:
  `https://user:pass@models.example.com/v1?key=abc` becomes
  `https://models.example.com/v1`.
- The value of each header you set yourself (`extra_headers`) is replaced by
  its SHA-256 hash. The header name stays.
- A connector is described by its name, type, endpoint
  (`scheme://host:port`), settings and version numbers, never by its
  credentials.

Host names, ports, providers and model names stay. They are not credentials,
and a reader needs them to run the work again.

Free text is published as written: the task text, the descriptions of
connectors and notes. Do not put secrets in them. The model inputs are what
the model received: if a task or a file the agent read contained a secret, the
model received it, and the record holds it as the audit store does.

## The audit store

The model inputs come from the audit store. An installation can run without
one (`databases.audit.enabled: false` in the Helm chart). Its records have no
model inputs and say so: `model_inputs` is `null` and `not_recorded` names
`audit_store_off`.

When the audit store is on but cannot be read, SRW serves no record and
answers `503`. Try again later. A record built at that moment would lack the
model inputs, and its digest would differ from the one served once the store
is back.

## Download a record

**With the API**, using a [personal access token](api.md#create-a-personal-access-token):

```bash
curl -sS -o run-record.json \
  -H "Authorization: Bearer $SRW_TOKEN" \
  "https://api.example.com/api/jobs/$JOB_ID/run-record"
```

A job's record needs the `jobs:read` scope. A session's record is at
`/api/persistent/threads/{thread_id}/run-record`; it needs `chat:read`, and
only the session's owner and admins can read it. The `ETag` header carries
the digest.

Save the body as it is. A tool that formats the JSON again changes the bytes,
and the digest no longer matches them. `curl -o` saves the bytes unchanged.

**With the srw CLI**, `srw record job/<id> --file run-record.json` saves a
job's record and `srw record session/<id>` a session's. srw checks the digest
and every text before it writes the bytes, unchanged. The
[srw CLI reference](cli-reference.md#srw-record) lists the flags.

**In the Cockpit**, open the menu of a job's row on the **Jobs** page and
choose **Download run record**. For a session, open its **Session settings**
pane and choose **Download run record**. The file is saved as the server sent
it.

**Over MCP**, the tool `get_job_run_record` returns a summary instead of the
document: the digest, checked against the bytes; each start's image digests
and connectors; a hash of each system message and tool list the job sent; and
the `not_recorded` list. It names the API path of the full document.

## Check the digest

`digest` is the SHA-256 of the canonical bytes of `record`. Those bytes appear
unchanged in the file, between `"record":` and the last `,"texts":`. Cut them
out and hash them:

```python
import hashlib, json, sys
body = open(sys.argv[1], "rb").read()
record = body[body.index(b'"record":') + 9 : body.rindex(b',"texts":')]
print("sha256:" + hashlib.sha256(record).hexdigest() == json.loads(body)["digest"])
```

Save it as `check.py` and run `python3 check.py run-record.json`. It prints
`True` when the file is intact.

The same in a shell. The file starts with `{"digest":"sha256:`, the 64 hex
digits of the digest and `","record":`, 93 bytes in all:

```bash
f=run-record.json
end=$(grep -bo ',"texts":' "$f" | tail -n 1 | cut -d: -f1)
head -c "$end" "$f" | tail -c +94 | sha256sum   # the hash of the record
head -c 82 "$f" | tail -c 64; echo               # the digest in the file
```

The two lines of hex must be equal. On macOS, use `shasum -a 256` instead of
`sha256sum`.

Long texts are not inside `record`. Every string of 1 KiB or more is replaced
by `{"$text": "sha256:<hex>", "bytes": <length>}`, and the text itself is in
`texts` under that key. The digest covers the hash, so each text is checked
by its own hash:

```python
import hashlib, json, sys
texts = json.load(open(sys.argv[1], encoding="utf-8"))["texts"]
for key, text in texts.items():
    assert key == "sha256:" + hashlib.sha256(text.encode("utf-8")).hexdigest(), key
```

## Cite the file you downloaded

SRW does not store records. It builds a record again from the stored facts
each time you ask for one. A later SRW release may render the same facts
differently, and the `format` field (`srw/run-record-v1`) marks that. So the
digest of a record you download after an upgrade may differ.

Keep the file you downloaded and cite its digest. That file is what your
reader checks.

A job that is still running has `"final": false` under `work`, and its record
changes while it runs. Download the record after the job has ended.

## Export a project's records

`GET /api/projects/{project_id}/run-records` returns the records of a
project's jobs, one page per request. It needs the `jobs:read` scope and
membership of the project. Jobs outside a project are read one at a time with
the job route.

| Parameter | Meaning |
|---|---|
| `since` | Only work created at or after this time. |
| `until` | Only work created before this time. Default: the time of the first page. |
| `limit` | Records per page, 1 to 500. Default 200. |
| `cursor` | The `X-Next-Cursor` header of the previous page. |
| `kind` | `job` (default) or `session`. `session` lists your own sessions in the project (an admin's: everyone's) and also needs `chat:read`. |

A page is newline-delimited JSON (`application/x-ndjson`). Each line is
canonical JSON:

- `{"body": "…", "sha256": "sha256:<hex>", "type": "text"}` for each long text
  the page has not sent yet;
- `{"digest": "sha256:<hex>", "record": {…}, "type": "record"}` for each
  record. Its `record` bytes are the same as in the single download, so the
  same slice checks the digest: between `"record":` and the last
  `,"type":"record"}`.

Work comes in the order it was created. The `X-Next-Cursor` response header
holds the cursor of the next page; the last page has none. Pass the cursor
back with the same `since`, `until` and `kind`, or leave them out; different
values are refused with `400`.

The first page fixes `until`, so work created during the export does not move
its pages. Nothing is held open between pages: to resume an interrupted
export, ask again with the last cursor you received. A page can also end early
when the audit store stops answering in the middle of it; ask for the same
page again.

A text is sent once per page. A record on a later page that refers to the same
text gets it again on its own page.

`srw record --project <project> --dir <dir>` runs the whole export for you. It
writes the records, each text once, a `SHA256SUMS` file and the cursor, and
the same command continues an interrupted export.
