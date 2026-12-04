---
title: Run record format
description: The srw/run-record-v1 format of a job's or a session's run record, field by field, with its byte, ordering and timestamp rules.
---

# Run record format

This page describes `srw/run-record-v1`, the format of the run record SRW
serves for every job and session. [Reproducing a job](reproducing-a-job.md)
explains how to download a record and check its digest.

The code is the source of this format. The record is built in
[`run_record.py`](../src/orchestrator/services/run_record.py), its values are
scrubbed in
[`run_record_scrub.py`](../src/orchestrator/services/run_record_scrub.py),
each start is written as described in
[`run_record_starts.py`](../src/orchestrator/services/run_record_starts.py),
connectors in
[`connector_delivery_facts.py`](../src/orchestrator/services/connector_delivery_facts.py),
image digests in [`image_identity.py`](../src/shared/image_identity.py), and
the model inputs are read in
[`audit_store.py`](../src/orchestrator/database/audit_store.py). Where this
page and the code differ, the code is right.

## The bytes

A record is served as one JSON document, the **envelope**:

```json
{"digest":"sha256:<64 hex>","record":{…},"texts":{…}}
```

- The bytes are canonical JSON as defined by RFC 8785 (the JSON
  Canonicalization Scheme), in UTF-8, with no newline at the end. Object keys
  are sorted and there is no white space between tokens.
- `digest` is `sha256:` and the lowercase hex SHA-256 of the canonical bytes
  of `record`.
- Because keys are sorted, `digest` comes first, `record` second and `texts`
  last. The bytes of `record` appear verbatim in the envelope: they start
  after the 93-byte prefix `{"digest":"sha256:<64 hex>","record":` and end
  before the last `,"texts":`.
- `texts` holds the long texts of the record by hash (see below).

The HTTP response has `Content-Type: application/json`, `ETag: "<digest>"`,
`Cache-Control: private, no-store` and
`Content-Disposition: attachment; filename="run-record-<id>.json"`. Nothing
about the request or the server, such as the time it was built or the
server's version, is inside `record`.

## Long texts

Every string value of 1024 UTF-8 bytes or more, at any depth of `record`, is
replaced by

```json
{"$text":"sha256:<64 hex>","bytes":<length in UTF-8 bytes>}
```

and the string goes into `texts` under the same key, once, however often it
occurs. The key is the SHA-256 of the string's UTF-8 bytes. Object keys are
never replaced. A reader puts each text back by its key; the digest covers
the hashes, and each text is checked against its own key.

## Values and order

- **Timestamps** are RFC 3339 in UTC with six digits of fractions and `Z`:
  `2026-12-03T10:01:00.123456Z`. A few are copied as their source wrote them:
  those inside a connector entry, an audit receipt's `closed_at`, and any
  timestamp inside a stored configuration (ISO 8601, often with `+00:00`).
- **Dates** are `YYYY-MM-DD`.
- **IDs** are strings: UUIDs in their usual form, and database row IDs (such
  as a model call's `request_id`) as decimal strings.
- **Numbers**: an integer outside ±(2^53 − 1) and a decimal value are strings.
  There is no `NaN` and no infinity.
- **Arrays** have a fixed order: starts by `started_at`, then `id`; the
  connectors of a start by `connector_id`; model-input variants and subagents
  by their first call; generations by number; `not_recorded` by `what`, then
  `why`.
- A field SRW does not know is `null`; a part a start could not capture is
  empty and named in that start's `capture_errors`.

## `record`

| Field | Content |
|---|---|
| `format` | `"srw/run-record-v1"`. A later release that renders the same facts differently changes it. |
| `work` | The job or session. |
| `config` | The configuration as requested, as resolved, and which orchestrator rendered it. |
| `starts` | One entry per start, in the order they happened. |
| `model_inputs` | What the model received, from the audit store, or `null`. |
| `coverage` | From when this installation records starts. |
| `not_recorded` | What SRW does not know about this work, and why. |

### `work`

| Field | Content |
|---|---|
| `kind` | `job`; for a session `session`, or `subagent` for a child session a job or a session started. |
| `id` | The job's or the session's ID. |
| `created_at` | When the job or session was created. |
| `status` | Its status when the record was built. |
| `final` | `true` once the work is over (a job `completed`, `failed` or `cancelled`; a session `ended`). Until then the record still changes. |
| `origin` | Jobs only: how the job was created, as on the job read. |
| `project_id` | The project, or `null`. |

### `config`

`requested` is what was asked for:

| Field | Content |
|---|---|
| `config_name` | The expert's name, as stored on the job or session. |
| `expert_id` | The ID of the stored expert, or `null`. |
| `config_override` | The per-job or per-session settings, scrubbed. |
| `task` | Jobs only: the task text, as written. |
| `dependencies` | The stored resources the frozen configuration was built from (for example `{uid, revision}` of an expert), or `null` without a frozen configuration. |
| `manifest` | A Job manifest as its author wrote it, scrubbed except its task text; `null` when SRW wrote the document itself. |

`resolved` is the configuration SRW froze for the work, in one of three
forms:

- `{"source": "snapshot", "execution_id", "harness_adapter", "generations"}`.
  `generations` lists every generation of the frozen configuration, oldest
  first, each as `{generation, created_at, revision, dependencies, document}`.
  A job usually has one generation; a session gets one more each time its
  settings change. `document` is the resolved document, scrubbed except its task text.
- `{"source": "dispatch_freeze", "config"}` for a job without a frozen
  configuration: the configuration its agent froze at dispatch, scrubbed.
- `null` when neither exists.

`rendered_by` has one entry per generation:

| Field | Content |
|---|---|
| `generation` | The generation number. |
| `orchestrator` | The orchestrator that rendered it: `release`, `revision`, `image_id`, `digest`, `pullable`, `registry_scope`, `reason`. `null` when the generation does not say. |
| `texts_from_generation` | The generation whose orchestrator rendered the prompts and instruction files. A settings change keeps the texts of the generation before it, so this can be an earlier generation. `null` for a document SRW did not render. |

### `starts`

| Field | Content |
|---|---|
| `id` | The start's ID. `not_recorded` refers to starts by it. |
| `started_at` | When the start was recorded. |
| `lane` | `pinned` or `stateless` for a job; `session_pinned` or `session_stateless` for a session. |
| `start_kind` | `start`, `resume`, `batch` (a stateless job), `attach` or `turn` (a session), `delivery` (a running session got a different list of connectors). |
| `execution_id`, `execution_generation`, `execution_revision` | The frozen configuration this start delivered, or `null`. |
| `delivery_path` | `snapshot`: the frozen configuration was delivered. `re_resolved`: the configuration was resolved at this start, and `delivered` holds it. `flat`: no frozen configuration; the agent may have loaded override rows, which are not recorded. `null`: not known. |
| `agent` | The agent process: `agent_id`, `pod_name`, `pod_uid`, `process_generation`, `build_sha`, `image`, `product_provenance`, `harness_image`, `reported_by`, `ownership_confirmed`. Every key is present; unknown is `null`. |
| `images` | One entry per container. |
| `orchestrator` | The orchestrator that delivered the start: `release`, `revision`, `image_id`, `digest`, `pullable`, `registry_scope`, `reason`. |
| `workspace` | `backend`, `provisioner`, `workspace_generation`, `pvc_uid`, `pod_uid`, `host_key_fingerprint`, and `vm` (`provision_generation`, `vm_uid`, `vmi_uid`, `launcher_pod_uid`, `rootdisk_pvc_uid`) or `null`. |
| `network` | `tier` and `public_internet`, as delivered. |
| `delivered` | What the start delivered beyond the frozen configuration, scrubbed: `{"set": {<JSON pointer>: value}, "removed": [<JSON pointer>]}`, pointers as in RFC 6901, sorted. On a `re_resolved` start, the whole delivered configuration. |
| `model_routes` | Per model slot (`llm`, `llm.summarization`, `auxiliary`, `subagents.llm`, each subagent): `slot`, `model`, `model_row_id`, `model_updated_at`, `endpoint_id`, `endpoint_updated_at`. |
| `connectors` | One entry per connector. |
| `capture_errors` | `[{part, reason}]` for each part this start could not capture. |

`agent.reported_by` says where the agent's identity comes from: `agents_row`
(the registration of the agent process the start was delivered to),
`claim_request` (what a stateless executor sent with its claim) or `none`.
`agent.ownership_confirmed` is `true` or `false` on a pinned job start and
`null` elsewhere.

An entry of `images`:

| Field | Content |
|---|---|
| `role` | `agent`, `session_agent`, `stateless_executor` or `workspace`; `vm_disk` for a VM's prepared root disk. |
| `container` | The container's name. Init containers and sidecars are listed too. |
| `requested_image` | The image the pod asked for. |
| `image_id` | The image ID the node reported, as reported. |
| `digest` | `sha256:<64 hex>`: the registry digest, or the node's own image ID for an image loaded without a registry. |
| `repository` | The repository of a registry digest, without its tag. |
| `pullable` | Whether `repository@digest` names an image a registry can serve. |
| `registry_scope` | `local` for a registry only the installation reaches, `remote` otherwise. |
| `reason` | Why there is no pullable digest. |
| `source` | `observed` (reported by the node), `pinned` (a driver image SRW pinned) or `resolved` (a VM disk SRW resolved). |
| `node_name` | The node that ran it. |

An entry of `connectors`:

| Field | Content |
|---|---|
| `connector_id`, `name`, `type` | The connector. |
| `name_seen`, `tool_name` | The name the agent knew it by, and its tool name. |
| `driver`, `plane` | The driver that bound it. |
| `delivered` | Whether SRW handed it to the agent. Whether the agent then used it shows in the tool list of the model inputs. |
| `not_delivered` | Why not: `deployment_gate_off`, `stdio_retired`, `over_per_execution_limit`, `delivered_by_mount`, `delivered_as_checkout`, `no_entry` or `runtime_not_allowed`. |
| `notice` | What the entry said it was missing. |
| `implied` | Why a knowledge base the start was not given was added. |
| `read_only`, `read_only_parts`, `access` | The level the agent bound it at, and where that came from (`link`, `creator`, `job`). |
| `description_seen`, `description_source` | The description the agent saw, as written, and whether it came from the project's note or the connector (`project_note`, `connector`, `none`). |
| `endpoint` | `scheme://host[:port]` only. |
| `config` | The connector's settings, never a secret. |
| `default_branch`, `cli_hint_present` | For repositories and command-line connectors. |
| `policy_revision`, `row_updated_at`, `resource_version`, `resource_revision`, `secret_version`, `secret_updated_at`, `credential_source` | Which version of the connector and of its stored credential was read. Never the credential. |
| `images`, `lease_owner` | The driver images it ran on, and the work whose lease it used when that was another job. |
| `capture_error` | Why the entry could not be built; it then has only its identity fields. |

### `model_inputs`

`null` when the record has none; `not_recorded` says why (`audit_store_off`
or `no_rows`). Otherwise:

| Field | Content |
|---|---|
| `main` | Each distinct pair of system message and tool list the work's own model calls sent, in the order of their first call. |
| `subagents` | The first call of each subagent. |
| `returned_models` | `[{requested, returned, calls}]`: the model a call asked for, the model the provider said answered, and how many calls. |
| `finish_reasons` | `[{finish_reason, calls}]`. |
| `calls` | `total`; `by_call_type` (`{total, ok, error, rejected}` per call type); `by_status`; `replayed` (rows written again after an outage of the audit store, which can be counted twice). |
| `receipts` | Whether every model call was archived. `state` is `complete`, `incomplete` or `unknown`; `complete`, `pieces` (one receipt per agent process of a job) and `totals` give the details. Sessions write no receipts, so theirs is `unknown`. |

An entry of `main` or `subagents`:

| Field | Content |
|---|---|
| `request_id` | The first call's ID in the audit store. |
| `first_at`, `last_at`, `calls` | When the pair was first and last sent, and how often. |
| `status` | The first call's outcome: `ok`, `error` or `rejected`. |
| `model`, `agent_type` | The model the call asked for, and the kind of agent. |
| `system_message` | The system message. Its date line is replaced by `Current date: <date>`, so calls on different days count as one pair. |
| `dates` | `main` only: the date lines the pair was sent with. |
| `date` | `subagents` only: the date line of the first call. |
| `tools` | The tool list as one string: the canonical JSON of the list the audit store holds. The store keeps no key order, so this is not byte for byte what the provider received. `null` when the call was archived without it. |
| `wire_params` | The request parameters as sent, when the transport reports them. |
| `model_kwargs` | The model settings of the call. |
| `subagent_id`, `subagent_type`, `subagent_handle` | `subagents` only. |

Both texts are usually longer than 1 KiB, so they are usually `$text`
references. Two variants with the same key have the same text.

### `coverage`

| Field | Content |
|---|---|
| `starts_recorded_from` | When this installation began to record starts. |
| `earlier_starts` | `none` when the work was created after that; `unknown` when it may have started before. |

### `not_recorded`

A list of `{what, why}`, with `refs` when the entry concerns some starts,
generations or calls only (start IDs, `generation:<n>`, call IDs).

| `what` | `why` |
|---|---|
| `connector_store_contents` | `outside_srw`: what a connector's store held. In every record. |
| `model_weights_and_provider_state` | `outside_srw`. In every record. |
| `mcp_server_identity` | `not_reported_by_the_agent`. In every record. |
| `config.resolved` | `no_snapshot_and_no_dispatch_freeze`. |
| `config.rendered_by` | `snapshot_without_rendered_by`, `rendered_by_unreadable` or `dispatch_freeze_names_no_renderer`. |
| `config_override_rows` | `flat_delivery_path`: override rows may have applied to these starts. |
| `vm_disk_digest` | `registry_or_golden_disk`. |
| `start.<part>` | The reason a start could not capture that part. |
| `earlier_starts` | `before_starts_were_recorded`. |
| `model_inputs` | `audit_store_off` or `no_rows`. |
| `audit_receipts` | `sessions_write_no_receipt`: sessions do not write receipts. |
| `tool_schemas` | `archived_without_tool_schemas`. |
| `wire_parameters` | `not_captured_on_this_transport`. |

## Scrubbing

Every reader gets the same record, so values are scrubbed before they go in:

- the configuration parts (`config_override`, `dependencies`, `manifest`, each
  generation's `document`, a `dispatch_freeze` config) and each start's
  `delivered`: keys named like credentials and pinned certificates are
  removed; URLs lose their user information, query and fragment; each value
  of an `extra_headers` mapping becomes `sha256:<hex>` of the value, except
  the headers SRW writes itself;
- the task text is published as written;
- the other parts of a start are built from a list of allowed fields that
  holds no credential;
- the model inputs are published as the audit store holds them.

## Bulk export lines

`GET /api/projects/{project_id}/run-records` returns newline-delimited JSON.
Each line is canonical JSON followed by `\n`:

```json
{"body":"<text>","sha256":"sha256:<64 hex>","type":"text"}
{"digest":"sha256:<64 hex>","record":{…},"type":"record"}
```

A text line comes before the first record of the page that refers to it. The
`record` of a record line has the same bytes as in the single download; its
digest is checked on the bytes between `"record":` and the last
`,"type":"record"}`.
