---
title: Automate SRW with the API
description: Call the SRW API from n8n, Zapier, scripts or curl with a personal access token, to create jobs and manage automations from outside the Cockpit.
---

# Automate SRW with the API

The Cockpit runs on the same HTTP API you can call yourself. Use it when a
schedule on the **Automations** page is not enough: start a job when an email
arrives, chain jobs together, or connect SRW to n8n, Zapier or your own
scripts.

From a terminal or a pipeline, the [srw CLI](cli.md) uses this same API, with
commands for the common tasks and `srw api` for everything else.

## Before you start

You need:

- the **API address** of your installation. With separate hostnames this is
  `https://api.<your-domain>`. A single-origin installation uses its one SRW
  address. Every endpoint path starts with `/api`.
- a **personal access token** (see below).

The full reference for every endpoint is part of your installation. Open
`<API address>/api/docs` for the interactive reference, `/api/redoc` for a
read-only version, or download the OpenAPI document from `/api/openapi.json`.
The **API documentation** link on the Automations page opens the same
reference.

To send calls from the interactive reference, choose **Authorize** and paste a
token. While you are signed in to the Cockpit in the same browser, those calls
run as you, with all your rights, whatever the token's scopes are. To see what
a token may do, open the reference in a private window.

## Create a personal access token

In the Cockpit, open **Settings → API Keys**.

1. Name the token after the tool that will use it, for example
   `n8n production`.
2. Choose its scopes. Give the token only the scopes the tool needs.
3. Choose an expiry: 30 days, 90 days, 1 year (the default) or never.
4. Copy the token. It starts with `ak_` and is shown only once. If you lose
   it, create a new one.

Send the token in the `Authorization` header of every request:

```text
Authorization: Bearer ak_<your-token>
```

If your installation uses a self-signed certificate, your tool has to trust it.
Export the certificate from the browser, or ask your administrator for it, and
name it in the call: `curl --cacert srw.pem …`,
`verify=ssl.create_default_context(cafile="srw.pem")` with Python's `httpx`, or
`NODE_EXTRA_CA_CERTS=srw.pem` in the environment of Node.js and n8n. Do not
switch the check off: your token would go to whoever answers.

A token acts as the user who created it and can reach only what that user
can reach. If the user is suspended, their tokens stop working.

A tool can check its own token with `GET /api/auth/me`. Beside `user`, the
answer carries `credential`: `method` (`pat` for a token), the token's
`token_name`, its `scopes` and `expires_at`. `GET /api/version` returns the
installation's `release_version`, `source_revision`, the
`manifest_api_versions` it accepts and, when set, the Cockpit's address as
`cockpit_url`. `job_idempotency_key: true` there says that creating a job
takes an [`idempotency_key`](#repeat-a-creation-safely), and `knowledge_api`
lists what the [knowledge base routes](#knowledge-bases) can do (`read`,
`write`, `changes`, `history`, `move`, `batch`, `files`, `pictures`). Check for
`files` before using [files and pictures](#files-and-pictures) and for
`pictures` before sending `kind` in a [search](#search). This flag tells you
the server supports file results. Check `index.files.embedding` on the
project's knowledge base to see if picture search is enabled. Older servers
may omit `knowledge_api` entirely.
`GET /api/users/me/capabilities` returns what its owner may use (the resolved
grants). These routes work with any token.

**Rotate** creates a replacement token with the same name, scopes and expiry.
The old token keeps working for 24 hours so you can switch your tool over.
A token with the `admin` scope can be rotated only while you are an admin.
**Revoke** stops a token immediately.

### Scopes

| Scope | Allows |
|---|---|
| `jobs:read` | Listing and reading jobs and automations, including a job's run record and a project's run record export; reading your [legion](#your-legion); reading projects, experts, skills, connectors, models and manifests; reading your own preferences, with your default models; validating, previewing and exporting manifests. |
| `jobs:write` | Creating, renaming, pausing, resuming, cancelling, approving and deleting jobs; creating and changing automations. |
| `live:start` | Starting [a talk on a live automation](#talk-to-an-automation-from-a-page), and nothing else. `jobs:write` does not include it. |
| `chat:read` | Reading and [searching](#search-your-sessions) sessions, their message history and their run records; with `jobs:read`, your sessions in the legion and the archived model requests of your sessions. |
| `chat:write` | Starting sessions and sending messages. |
| `knowledge:read` | Listing, reading and searching [knowledge notes](#knowledge-bases), reading their [history](#history-and-undo), listing deleted notes, reading [files](#files-and-pictures), and reading sources and citations. |
| `knowledge:write` | [Creating, changing, moving and deleting notes](#write-notes) and [files](#files-and-pictures), [several changes at once](#several-changes-at-once), [restoring notes](#history-and-undo) and rebuilding the index. |
| `memory:read` | Reading your own notes, and [the memories](#memories) of your projects and officers. |
| `memory:write` | Changing your own notes, and making and changing the memories you may write. |
| `resources:write` | Applying manifests and deleting stored resources: the configuration of your own account and of projects you can edit. This changes what later jobs run. A manifest that contains a Job also needs `jobs:write`; one that contains a Project also needs `projects:write`. |
| `projects:write` | Creating, changing and deleting projects through manifests, including what a project's officer may spend. Used together with `resources:write`. |
| `admin` | Everything above, plus the direct routes that create, change and delete projects, experts, skills, connectors and models, changes to the shared catalog, and administration. Only an admin can create a token with it. |

`knowledge:read:<id>` and `knowledge:write:<id>` open one knowledge base and
nothing else, see [A token for one knowledge base](#a-token-for-one-knowledge-base).

`write` does not include `read`: a tool that creates jobs and then checks on
them needs `jobs:read` and `jobs:write`. A request whose token lacks the
scope gets `403` with `Insufficient token scope: requires …` naming the
missing scope.

A token without `admin` can use projects, experts, skills and connectors in
the jobs it creates. It can change them through manifests only. With
`resources:write`, `POST /api/manifests/apply` and
`DELETE /api/resources/{id}` change what you could change in the Cockpit: your
own account, and projects where you are an editor or the owner. The shared
catalog stays with admins. To change a resource that exists, `apply` needs the
version you read: `expected_versions` maps its identity, `Kind/Scope/scope
name/name`, to its `resourceVersion`, for example
`{"Expert/Account/<user id>/front-desk": 4}`. Without it the answer is `409`.
Creating, changing or deleting a project, expert,
skill, connector or model through its own route (for example
`PATCH /api/projects/{id}`) still needs `admin`. Creating a connector
(`POST /api/datasources`) also needs the `create_datasources` grant, which
everybody has until an administrator limits it; without it the answer is `403`.

Tokens cannot create or change other tokens, SSH keys or MCP tokens, and they
cannot open WebSocket connections. The same holds for an MCP token: access
tokens and SSH keys are created, listed and removed only by a signed-in user
in the Cockpit. A token can still get the short-lived attach token an SSH
connection needs (see the SSH access guide).

A scope allows a kind of request; your role in a project still applies. To
rename, pause, resume, cancel or approve a job in a project, reply to its
agent, open its IDE or copy its deliverables to the cloud again, you must own
the job or be an editor or owner of the project. A viewer reads, and gets `403`
on these requests. A viewer can still open a review session of their own on a
job's delivered work.

## Jobs

### Create a job

```bash
curl -sS -X POST "https://api.example.com/api/jobs" \
  -H "Authorization: Bearer $SRW_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
        "description": "Summarize the pull requests merged this week.",
        "expert": "scholar",
        "config_override": {"autonomy": "review"}
      }'
```

The response is the new job. Its `id` is what the other job endpoints take.

The fields most integrations use:

| Field | Meaning |
|---|---|
| `description` | Required. What the agent should do. It is also how the job is listed until it has a name. A job you start with a longer task is named by your auxiliary model a few seconds after it is created; `PATCH /api/jobs/{id}` sets a name of your own. |
| `expert` | The expert that runs the job: a bundled expert name such as `scholar` or `developer`, or the ID of an expert from the Cockpit. `GET /api/experts` lists what you can use; voices for live jobs are not experts for a job and have [a list of their own](#choose-the-voice-of-a-live-job). Leave it out to use the installation's default worker expert. An expert that names a skill you cannot see (another user's private skill) is refused with `422`, naming the skill. |
| `project_id` | Run the job in a project. You need at least the editor role on it. |
| `priority` | 0 to 10, default 5. |
| `phases` | `true` or `false`: whether the job plans in phases. Without phases the job does its task directly and ends with `job_complete`; with phases it plans, works through todos in phases and reviews its result, for long work. Leave it out to use what the project default or the expert says, which is `false` unless one of them sets `phases`. A job that starts inside a live session (`live_session`) always plans in phases, so `false` is refused there. `GET /api/jobs` and `GET /api/jobs/{id}` return `phases` for each job (`null` for a job from before this setting and for one on a custom harness). |
| `network_tier` | The network of the job's workspace: `no-internet`, `internet-only` or `home-allowed` (see [Network](#network)). Leave it out to use the project's default, then the installation's. |
| `memory` | The memory the job starts with, by name or ID: the job goes on as whoever it belongs to (see [Memories](#memories)). Leave it out and the job is nobody in particular. |
| `config_override` | Per-job settings. `{"autonomy": "review"}` stops the job for your review when it finishes; `"full"` completes it without stopping. A job at `"full"` whose agent says it could not do the task ends as `failed`, with the agent's reason in `error_message`. A header with a credential in `llm.extra_headers` reaches the model provider, and every read shows its value as `***`; send the value itself, a `***` is refused with `422`. |
| `instructions` | Extra instructions for the agent. |
| `idempotency_key` | 1 to 128 characters of your choice that make the request safe to send again (see [below](#repeat-a-creation-safely)). |

The reference lists the remaining fields.

The job starts with status `created` and waits until an agent is free. It
then moves to `processing` and ends as `completed`, `failed`, `cancelled`, or
`pending_review` when it waits for your review.

#### Repeat a creation safely

A job can exist although your request timed out: SRW stores the job first and
sets up its Git repository and workspace after that. Send an
`idempotency_key` with every creation you may have to send again:

- The first request with a key creates the job.
- The same request with the same key gets that job, as it is now, instead of a
  second one. This also works while the first request still runs.
- The same key with a different body is refused with `409` and the code
  `idempotency_key_reused`.
- When the job was deleted in the meantime, the answer is `409` with
  `idempotency_key_job_deleted`, and nothing starts again.
- A request that was refused does not use up its key.

Keys belong to the user, not to the token, and do not expire. Without a key
every request creates a job. An installation that does not list
`job_idempotency_key` in `GET /api/version` ignores the field.

### Start a job later

`POST /api/scheduled-jobs` plans a job that starts once at a set time:

```bash
curl -sS -X POST "https://api.example.com/api/scheduled-jobs" \
  -H "Authorization: Bearer $SRW_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
        "request": {
          "description": "Summarize the pull requests merged this week.",
          "expert": "scholar"
        },
        "start_at": "2027-01-15T15:00",
        "timezone": "Europe/Berlin"
      }'
```

| Field | Meaning |
|---|---|
| `request` | Required. The job, with the same fields as for [`POST /api/jobs`](#create-a-job). A live job (`live_session`) cannot be planned. |
| `start_at` | The date and clock time, such as `2027-01-15T15:00`, in `timezone`. |
| `start_in` | A delay instead of `start_at`: `45m`, `3h`, `2d` or `1h30m`. Days keep the clock time when the clocks change. |
| `timezone` | The name of the time zone, such as `Europe/Berlin`. Leave it out to use the one in your user settings; if there is none, a `start_at` is refused. |
| `as_me` | For a running agent only (its tool `schedule_job` sends it): `true` plans the agent's own next run. The job starts with the memory, the expert, the settings and the connectors that the agent has, so `request` holds only what the run is for. Refused for an agent that was started without a memory, and for a person, who names `memory` in `request` instead. |
| `idempotency_key` | As for a job: the same request with the same key gets the same planned job, as it is now. `state` and `message` say when it has started, was cancelled or could not start. |

Fields the endpoint does not know are refused. The job is checked as if it
started now and refused with the same errors. A time that has passed, or that the clock
change skips, is refused with `422`, and the message says what to send instead.

In the answer, `message` says in words when the job will run, with the weekday
and the zone. Show it to the person who asked. No job exists yet: when the time comes,
SRW starts it as if you had sent the request then, with the settings,
model defaults and rights of that moment.

| Request | Does |
|---|---|
| `GET /api/scheduled-jobs` | Lists what is still to come and what could not start, the next one first, as `scheduled_jobs` with `has_more`. Filter with `state` (can repeat), `project_id` and `limit`. |
| `GET /api/scheduled-jobs/{id}` | Returns one, with the stored `request`. |
| `PATCH /api/scheduled-jobs/{id}` | Changes the time (`start_at` or `start_in`, and `timezone`), the task (`description`), or both. A new time also plans one again that could not start, unless it would be refused for the same reason. |
| `DELETE /api/scheduled-jobs/{id}` | Cancels it, or clears away one that could not start. |

| `state` | Means |
|---|---|
| `planned` | Its time has not come. `starting` is `true` for the moment in which it starts. `delayed` is `true` when a try did not get through, for example because the database did not answer; SRW tries again, and `status_text` says why. |
| `started` | The job exists. `job_id` is its id. |
| `failed` | The job was refused when its time came, for example because its project is archived. `status_text` is the reason, and the person it belongs to gets a notification. |
| `cancelled` | Somebody cancelled it. |

A row with `automation_id` is a run of an [officer](#project-officers): one it
planned itself with `as_me`, or one asked for with `run-now` while it was busy.
`officer` is its name. The officer does one run at a time, so such a run can wait
after its time has come: `delayed` is then `true`, `status_text` says why, and
`waits_for` is `in_line` (another run is at work or before it), `on_hold` or
`daily_limit`. It waits as long as it takes and does not fail for it.

If SRW was not running at the time, the job starts when SRW is back, however late, and
its agent is told so. Once a job has started, `PATCH` and `DELETE` answer `409`
with the code `already_started` and the `job_id`: control the job itself then.

An installation from before this endpoint answers `404` and starts nothing.
For work that repeats, use an [automation](#automations).

### Follow and control a job

| Request | Does |
|---|---|
| `GET /api/jobs` | Lists the jobs you can see. Filter with `status`, `origin` or `project_id` (each can repeat); `search` finds the jobs that have every word of it in the task text or the name, in any order; words in quotation marks are one phrase, and a word can also be the start of the ID. `POST /api/jobs/search` takes the same text as `query` in its body, with `origin` and `limit`, so that no address holds it. Each job has `held_by` and `held_by_job_id`, as in its progress below, and `freeze_type`, the kind of stop it is at (for example `project_archived`) or `null`. |
| `GET /api/jobs/{id}` | Returns one job, including its `status`, its network (`network_tier`) and where that came from (`network_tier_source`, see [Network](#network)). `model` and `model_source` name the model it runs on, `expert_display_name` its expert, and `admission_model_notices` the default models its creation skipped. `review_skipped` is `true` for a completed job that was set to be reviewed by a critic and never was, for example because it was approved by hand before a critic started. `pending_approval_request_id` is the open request for a root command or a VM that the job waits for, or `null`. `cancelled_by` says who cancelled a `cancelled` job: `kind` is `person` (with `user_id` and `name`) or `agent` (an officer or another job that acted by itself, with its `job_id` or `thread_id`), and `at` is when. It is `null` for a job that is not cancelled, for one the platform cancelled, for example at its time limit, and for one cancelled before this was kept. The complete configuration the job was admitted with, `resolved_config`, can be several hundred kilobytes and is left out; add `?include=resolved_config` to get it (without credentials). |
| `GET /api/jobs/{id}/run-record` | Downloads the job's run record: its configuration, each start's software and connectors, and what the model received, as one JSON document with a digest. See [Reproducing a job](reproducing-a-job.md). |
| `GET /api/jobs/{id}/progress` | Returns the job's progress and `status`. `held_by` says what holds a `paused` job, and is `null` for any other. `completion_report_parked`: the server could not process the job's last report, and a resume is refused until an administrator releases it. `worker_execution_outcome_unknown`: a command was interrupted and nobody knows whether it finished, so a resume is refused. Any other value, such as `public_pause`, waits for a resume. `held_by_job_id` is the parent job (or one further up) that is paused, failed or cancelled; this job goes on when that one does. It is only given for a `created` or `paused` job, and only when `held_by` is `null`. A `paused` job with neither is picked up again by itself, unless it is frozen (`freeze_data` in `GET /api/jobs/{id}`, `freeze_type` in the list): then it can wait for a resume or a decision. `tasks` is the list of steps the agent keeps for itself (`id`, `description`, `status`, `priority`, `notes`, `created_at`, `completed_at`), current while the job runs and empty for a job that keeps none. |
| `GET /api/jobs/{id}/result` | Returns what the job handed in and what the server found (see [Read the result](#read-the-result)). `404` until the agent has reported a result. |
| `GET /api/jobs/{id}/result/items/{item_id}/content` | Downloads one deliverable or evidence file by its `id` in that answer. |
| `PATCH /api/jobs/{id}` | Renames the job. Body: `{"title": "…"}`, at most 200 characters; `{"title": null}` removes the name. The task text (`description`) does not change. |
| `PUT /api/jobs/{id}/pause` | Pauses the job. It stays paused until you resume it. |
| `POST /api/jobs/{id}/resume` | Resumes a paused or failed job. Optional body: `{"feedback": "…"}`. A job that stopped for a review needs the feedback, in `pending_review` and also when it was cancelled at the review of a phase: without it the answer is `422` with the code `feedback_required` and nothing changes. To accept the work as it is, approve the job. A job that has not started yet (`created`) while its workspace is still starting is left as it is (`200`, the message says it has not started), and with `feedback` the answer is `409` `job_not_started`. If that workspace ran out of time starting, the call replaces it and the job starts on the same storage. If the job's VM could not be created, the server first checks that nothing of it is left. Shortly after the failure the answer can therefore be `409` with `vm_stop_unproven`: send the resume again after about three minutes. `409` with `vm_stop_needs_help` means that waiting does not help: an operator has to copy files out of the VM's disk and delete the VM first. While the job's VM is being replaced, or that VM or its disk is still being cleaned up or deleted, the answer is `409` and the job stays as it is; the message says why. The code `job_disk_delete_left_open` means that an earlier `DELETE /api/vms/{id}`, with the job's `id`, was not finished: send that again, then the resume. If the VM does not answer, this version of the server cannot finish it. `job_old_vm_left` means that an operator has to delete the job's old VM first. `job_old_vm_counted` means that CPU and memory are still reserved for that VM, and that an operator has to look at it. `job_vm_not_ready`: the job waits for a VM that is not ready. If the VM is still starting, the job goes on without a resume; if this lasts, cancel the job; once its VM is gone, a resume works. `job_vm_still_there`: the job has ended and its old VM is still there. Send the resume again after a few minutes; if this lasts, an operator has to delete the VM. Copy out the files that are still needed before that, because the disk can go with the VM. |
| `POST /api/jobs/{id}/approve` | Approves a job in `pending_review`. A job that stopped after a phase goes on with the next one; any other job is completed. Optional body: `{"notes": "…"}`. A job that was sent back to work with feedback answers `409` until it stops for its next review. Only when the VM could not be started for that, after all its attempts, does the approval go through, and the feedback is not worked on. |
| `PUT /api/jobs/{id}/cancel` | Cancels the job. `409` with `job_editor_open` means that the editor (IDE) of a job on a VM is open: close it, then cancel the job again. If the VM is asleep, its disk is kept until you delete the job. `"cleanup_pending": true` in the answer means the job is cancelled and its workspace is still being released in the background; there is no need to cancel again. |
| `DELETE /api/jobs/{id}` | Deletes the job. Only its creator, the project owner or an admin can delete it. A job that still keeps its workspace container, such as one in `pending_review`, answers `409` with the code `job_workspace_kept` and deletes nothing: cancel it first. A job on a VM is deleted directly, together with its disk, also in `pending_review`. The server first checks whether such a delete can finish, and a refused one leaves the job as it was. `409` with `job_running` (an agent still works on the job) or `job_not_cancelled` (its VM still runs) means: cancel it first. `503` with `job_editor_open` means that the editor (IDE) of the job is open: close it, then delete the job again. An editor tab that has no connection any more holds neither a cancel nor a delete. `503` with `job_approval_pending` means that the approval of the job is still being written into its repository and its project: send the delete again in a minute. A delete waits for that at most ten minutes after the approval. `503` with `vm_in_use` means that its VM is just being made, that an agent still works in it, that the end of the job is still being processed, or that the server is still stopping, waking or repairing the VM: send the delete again in a minute. A job that waits while its VM falls asleep or wakes is cancelled by the first delete. A job in the shared pool that still waits for its first VM is cancelled by the first delete, which answers `503` with `job_cancelled_vm_not_given_up`: send the delete again in a minute. For about a minute after the cancel, while its workspace is released, a delete answers `503` with `job_workspace_releasing`; send it again then. `503` with `job_workspace_still_running` means that a process in that workspace has not ended yet: send the delete again in a few minutes. If it stays like this for more than half an hour, an administrator has to check the workspace. `503` with `job_git_unreachable` means that the Git server did not answer, or answered with an error of its own, so the job's repository could not be deleted. Nothing of the job was deleted: send the delete again in a moment. `409` with `job_git_needs_admin` means that the repository cannot be deleted until an administrator does something. Nothing of the job was deleted, and the log of the orchestrator names the reason. If Git refuses the login (`401` or `403`), correct `GITEA_ADMIN_USER` and `GITEA_ADMIN_PASSWORD`. If Git was taken out of the installation, set it up again with the same `GITEA_ADMIN_USER`; it may be empty, and it can be taken out again after the delete. If the repository belongs to another Git user, set `GITEA_ADMIN_USER` back to that one for the delete. If somebody changed the description or the name of the repository, or moved it to another owner (the log says `301` or `307` for these two), delete the repository in Git by hand. Then send the delete again. `503` with `job_volume_changed` means that the volume claim of the job was changed by hand: the message names it, and an administrator has to correct or delete that claim. When the job's VM does not answer, the server stops it from outside and deletes its disk. The job stays until the stop is proven, which takes at least six minutes. Until then a delete answers `503` with `vm_stop_unproven`, and the message says how many minutes are left, or that the VM's node could not be checked. The server goes on by itself when the job has ended; a delete after that removes the job. A job that only waits (`paused`, for example) goes one step further with each delete, and is cancelled once its VM is gone. If its disk was kept, it is cancelled only together with the delete of the disk. A job whose disk is being deleted cannot be resumed (`409` with `job_disk_being_deleted`): send the delete again. `409` with `job_disk_delete_needs_update` means that this version of the server cannot delete a disk that was kept when a VM of the job was stopped, also when the job runs on another VM since. `409` with `job_vm_delete_needs_update` means that it cannot finish the delete of the job's VM. The VM was recorded without a resource charge; or the job runs in the shared pool and `orchestrator.vmJobCancelRetention` is off; or its disk was deleted before; or the job ended before its first VM was made. (A cancelled job of the shared pool that only waited for free capacity, `vm.resourceAdmission`, can be deleted. A child job cannot, nor one with a prepared disk or with a repository that could not be created.) Delete the job again after an update of the server. `409` with `job_vm_not_made` means the same for a job that has not ended, and there is a way out: wait until the job has its VM, then cancel the job and delete it. `409` with `job_vm_creation_stopped` means that the creation of its VM stopped with an error: resume the job, and when its VM is there, cancel the job and delete it. The codes `job_vm_not_made_let_it_end` and `job_vm_creation_stopped_let_it_end` mean the same for a job of the shared pool that the server could not delete after a cancel: let the job run to its end instead, then delete it. That is so as long as `orchestrator.vmJobCancelRetention.enabled` is off, and never for a child job. An administrator can turn it on. `409` with `job_vm_delete_left_open` means that an earlier `DELETE /api/vms/{id}`, with the job's `id`, was not finished: send that again, then delete the job. If the VM does not answer, this version of the server cannot finish it: delete the job after an update of the server. `409` with `vm_recovery_paused` means that the recovery of the job's VM is paused and does not go on by itself: retry the recovery or, if the job has not ended, cancel the job, then delete it. A job whose VM could not be created can answer `503` with `vm_stop_unproven` too, shortly after the failure: send the delete again after about three minutes. `409` with `vm_stop_needs_help` means that waiting does not help: an operator has to start the VM once, or has to bring back the node it ran on or remove that node from the cluster, or has to copy files out of its disk and delete the VM. The message says which, and names the command. `409` with `vm_disk_unknown` means that a disk has the name of the job's disk, but the server has no record of it. The job is unchanged; the message names that disk, and an administrator has to look at it and delete it first. `503` with `vm_check_failed` means that the server could not check whether the VM and its disk are gone: send the delete again in a few minutes. What was said in the job's talks goes with it (see [What a delete removes](#what-a-delete-removes)). |

`GET /api/jobs/{id}` and the job list also carry `workspace_lifecycle`, the
state of the job's own workspace apart from the job's status. For a job on a
container it is `null` for a finished job, for a sub-job that works in its
parent's workspace, and while the workspace simply runs. With
[idle release](../helm/README.md#idle-release-for-container-workspaces-preview)
on, a container workspace reports `{"state": …, "since": …, "reason_code": …}`
(a VM workspace reports its own states in the same field):

| `state` | Means |
|---|---|
| `releasing` | The workspace is being saved and its pod released. |
| `suspended` | The workspace is asleep. A resume or a reply brings it back. With the `reason_code` `last_pod_stopping` that was asked for, and it starts when its last pod has stopped. |
| `waking` | The workspace is starting again from its saved files. With the `reason_code` `last_volume_busy` a resumed job waits until the volume of its last run is free or deleted. |
| `wake_held` | Bringing it back failed several times, or its volume is not there, and it waits for a resume. `reason_code` is `restore_failed`, `workspace_start_failed`, `snapshot_store_unavailable`, `volume_missing` or `volume_replaced`. |

With `volume_missing` the volume the job's files are on is gone. When a person
resumes the job, it goes on from its Git repository, without the files that were
never pushed. With `volume_replaced` another volume claim has the name of the
job's own, as after a restore from a backup. The files may be in it, so an
administrator should look before the job is deleted; a resume answers `409`.
The same is said of a job in a VM whose disk was kept and is not there when its next
VM is to be made: no VM is made on an empty disk. When a person resumes such a job,
the answer also says whether a saved copy of its files is in the snapshot store. A
job that was cancelled can need its old disk; its resume then
answers `409` for good, and a new job is needed. With `volume_unchecked` the server
can't check yet whether the disk is there, and asks again.

The job keeps its own status in each of these states: a job in
`pending_review` whose workspace is asleep is still in `pending_review`.

A finished job reports `null` too, with one exception. When a job ends, SRW
saves the files of its workspace and then deletes the workspace. If the files
could not be saved, the workspace is kept and `workspace_lifecycle` says so
until it is saved or deleted. For a job on a volume the volume is what is kept,
its fields are the same, and the job can be resumed: it goes on with the files on
the volume, and the `409` below does not apply:

| Field | Means |
|---|---|
| `state` | `unsaved`. |
| `since` | When saving it failed first; for a job on a volume, when the volume was kept. |
| `reason_code` | Of the last try: `snapshot_failed`, `snapshot_store_unavailable` or `workspace_unreachable`. `volume_being_deleted`: somebody deleted the volume of the job before its files were saved. It is not kept then, and the files are lost. |
| `next_retry_at` | When SRW tries to save it again. `null` when no further try is planned, and for a job on a volume while the snapshot store is down: SRW asks the store again every ten minutes. |
| `kept_until` | When the workspace is deleted, saved or not ([`workspace.unsavedKeepDays`](../helm/README.md#a-finished-job-whose-files-could-not-be-saved), 7 days by default). `null` keeps it until the job is deleted; for a job on a volume it is always `null`. |

The job's status does not change. While a failed or cancelled job is in this
state, `POST /api/jobs/{id}/resume` answers `409` with
`"code": "workspace_files_not_saved"` and makes the next try due at once, so
resume it again a few minutes later. Once the files are saved, the job's IDE can
open them; the resumed job itself starts again from its Git repository. To give
the unsaved files up instead, send `{"discard_unsaved_files": true}` with the
resume: the workspace is deleted with them. The answer is
`409` "Workspace cleanup is still pending" while the deletion is not finished:
repeat the resume then. A workspace that runs but does not answer is deleted
only once it answers again or its containers have ended.
`DELETE /api/jobs/{id}` deletes the workspace with the job.

When a job fails or is cancelled, SRW saves the files of its workspace and
deletes it. Until that is done, `POST /api/jobs/{id}/resume` answers `409` with
`"code": "workspace_cleanup_in_progress"` and changes nothing: send the resume
again a minute later. So it does while the volume of the job is being deleted
because its files are saved. When the job's end was cut off, for example by a restart
of the orchestrator, the background clean-up takes over about ten minutes
later. If the answer stays the same for more than half an hour, an
administrator has to check the workspace: one that runs but does not answer is
deleted only once it answers again or its containers have ended.

`GET /api/jobs/{id}` and the job list also carry `workspace_creation`, the
start of the job's container workspace. It is `null` when no start is under
way. A job whose workspace does not start keeps its status (`created`, or
`paused` after a resume), so a client that waits for a job should read this
field too:

| Field | Means |
|---|---|
| `stage` | `scheduling` (the cluster looks for a node) or `readiness` (the pod has a node). |
| `state` | `observing`, `waiting_capacity`, `starting`, or `attention` (the start stopped). |
| `reason_code` | Why. With `attention`: `pull_deadline`, `readiness_deadline` or `ssh_deadline` (the workspace ran out of time), `invalid_image`, `invalid_configuration`, `container_exited`, `network_policy_unenforced` or `network_gate_unreachable`. |
| `readiness_deadline_at` | Until when the pod must be ready, or `null` before it has a node. |
| `exit_code` | The container's exit code with `container_exited`, else `null`. |
| `automatic_retries` | How often SRW has already started this workspace again by itself. |
| `automatic_retries_left` | How often it still will. |

SRW replaces a workspace that ran out of time by itself, on the same storage,
within about a minute and at most twice per start of the job
([`workspace.startRetries`](../helm/README.md#container-startup-stage-rollout)).
`attention` with `automatic_retries_left: 0` waits for you: after one of the
three deadlines `POST /api/jobs/{id}/resume` starts the workspace again (and
allows the automatic retries again); after any other reason a new start would
fail the same way, so fix the cause or cancel the job. The `srw` CLI shows the
same in `srw describe job`.

`GET /api/jobs/{id}` and the job list also say where the job's workspace last
came from. `workspace_restored_from` is `"snapshot"` when the workspace was
brought back from its saved files, and `"git"` when it was rebuilt from the
job's Git repository; files that were never pushed are missing then. That is
also said of a job in a VM whose disk was deleted when the job ended, or was lost.
`workspace_restored_at` is the UTC time of that. Both are `null` for a job
whose workspace was never brought back, or was kept as it was.
`GET /api/jobs/{id}` also has `workspace_saved_copy`. It is `true` when the job
ran in a VM and its files were saved before the old disk was deleted. That copy is
in the snapshot store and was not put back. It goes with the job's snapshots when
their period is over, and the field is `false` then.

`snapshot_kept_until`, on the same two, is the UTC time until which the saved
files of a finished job are kept, so that its IDE can open them: the period an
admin set for ended jobs in the Cockpit after the job ended, or, without one,
`s3.snapshotRetentionDays` (90 days). A failed or cancelled job counts from its
last change, and files that could only be saved later count from then. It is
`null` for a job that is not finished, for a job without saved files, while
files of the job may still be saved (its volume, its workspace or its VM's disk
is kept), and when the period is 0, which keeps them for ever.

`GET /api/jobs/{id}/ide`, the status of a job's Web IDE, carries
`"git_fallback": true` when the IDE was opened from the Git repository and
not from the job's saved files. The field is absent otherwise. When the volume
the job's files are on is gone or was replaced, `status` is `failed` and `code`
is `volume_missing` or `volume_replaced`. A personal access token needs
`jobs:write` for this request.

`GET /api/persistent/threads` and `GET /api/persistent/threads/{id}` return
`container_lifecycle` for a session whose workspace is a container pod that
idle release can put to sleep. It has the shape of `workspace_lifecycle`.
`state` is `suspended` (asleep: the home folder is saved, or stays on its
volume, and the pod is gone; a message or an SSH connection wakes it), `waking`
(the workspace is being started in a new pod with its files) or `release_held`
(putting the workspace to sleep failed several times). `since` is a UTC time or
`null`; `reason_code` is `cluster_refused`, `release_failed`,
`store_unreachable` (the release is held because the snapshot store cannot be
reached), `start_timed_out` (the workspace's new pod did not become ready in
time and is being replaced), `volume_missing` (the volume the session's files
are on is gone; the session can only be ended or deleted), `volume_replaced`
(another volume claim has the name of the session's own, as after a restore from
a backup; the files may be in it, so an administrator should look before the
session is deleted) or `null`;
`idle_expires_at` and `next_retry_at` are always `null`. It is `null` for every
other session; a VM session reports `workspace_lifecycle` instead. There too
`reason_code` is `volume_missing`, `volume_replaced` or `volume_unchecked` when the
session's kept disk is gone, was replaced, or can't be checked yet.

An ended VM session has `vm_files_not_saved` when the files in its VM are gone.
Its value is `no_snapshot_store`: the disk went with the VM, and the installation
has no snapshot store. The answer of the request that ended the session has the
field too, with a `message`, if the session has ended by then. It is absent
otherwise.

SRW does not send webhooks yet. To act when a job finishes, poll
`GET /api/jobs/{id}` until its status is one of the end states above.

#### What a delete removes

Deleting a job also deletes its talks: the transcript, what the voice was told,
and what a page sent along at the start (`briefing`, `place`). A talk that is
still running is ended first and its cost is recorded. If it cannot be ended, the
answer is `503` with the code `live_talk_running` and nothing is deleted: end the
talk, or repeat the request in a few minutes.

These stay after a delete:

- what the talks cost: their length and price, without words;
- the copy in the audit store, when the installation has one;
- database backups, until they expire (30 days by default when they are kept in
  an object store);
- notes and memories the job wrote.

A talk that has no job, such as a refused call, is deleted with its connector.

### Read the result

`GET /api/jobs/{id}/result` answers for a job that waits for review and for a
finished one. The server looks every deliverable up in the job's repository at
the commit the job ended on; it does not take the agent's word for it.

| Field | Meaning |
|---|---|
| `job_status` | The job's status now. The answer is always the last result the agent handed in. It is current while the status is `pending_review`, `reviewing` or `completed`; with any other status the job has gone back to work, failed or been cancelled since. |
| `verdict` | `state` is `ready`, `look` (needs a closer look) or `problem` (something is missing or failed, or the agent said that it could not do the task: `could_not_do`). `reasons` lists why, strongest first, as `{"code": …, "count": …}`. |
| `summary`, `notes`, `outcome` | What the agent wrote, or `null`. |
| `checks` | What the agent says it checked: `title`, `status` (`passed`, `failed`, `not_checked`), `detail`, and the `evidence_ids` of the files that show it. |
| `deliverables` | Each named deliverable with its `status`: `found`, `empty`, `missing` or `not_checked`. For the last one `reason` says why: the file is in an attached repository (`in_repository`), it is a knowledge note or a pull request, or the job's repository could not be read (`storage_unavailable`). A `found` file over 25 MB has the reason `too_large`: it is there, but the content request answers `413`. A symbolic link does not count as a file. |
| `evidence` | Screenshots, reports, recordings and other files that show the result. `origin` is `declared` when the agent listed the file and `collected` when it only left it in the workspace's `evidence/` folder. When the agent listed evidence, copies of a listed file and files unchanged since an earlier round are not collected. |
| `review` | The reviewing agent's last word (`approved` or `returned`), the number of rounds and its open findings, or `null`. |
| `citations` | How many citations the job has and how many are verified, or `null`. |

The answer lists up to 200 deliverables and 40 checks. When there are more, the
missing and empty files, the required ones and the failed checks are listed
before the rest, and `verdict` counts every deliverable the job named.

A job can hand in up to 40 evidence files: 8 MB for an image, 25 MB for any
other file, 100 MB together. A file above a limit is listed as `unavailable`
with the reason.

`preview` says how a file can be shown, or is `null`. The server decides the
type from the file's bytes. The content request sends every text, HTML
included, as `text/plain`; a file without a preview is sent as an attachment.
Values that look like secrets are removed from evidence text, and
`X-Redacted-Count` says how many. A deliverable is sent unchanged.

## Network

Each job and session runs on one of three networks. It is decided when the
job or session is created and does not change afterwards.

| Network | The workspace reaches |
|---|---|
| `no-internet` | Only the cluster's own services. |
| `internet-only` | Those and the public internet. |
| `home-allowed` | Those and private and LAN addresses. |

Choose it with `network_tier` when you create a job (`POST /api/jobs` or
`POST /api/projects/{id}/jobs`) or a session (`POST /api/persistent/threads`).
Leave it out to use the project's default, or the installation's when the
project has none.

- Anyone may choose a narrower network than the default. Only an admin may
  choose a wider one.
- A job that another job or a session starts never gets a wider network than
  the one that started it or its project's default, also when an admin's agent
  starts it. Without `network_tier` it gets the narrower of the two.
- A refused choice answers `422`, and the message names the networks you may
  choose. A network the installation has no policy for is refused with `422`
  as well, and so is `no-internet` for a VM workspace.
- Without a workspace pod (no workspace, or a virtual one) the setting only
  stops the agent's own web tools.

`GET /api/jobs/{id}` and `GET /api/persistent/threads/{id}` return the network
as `network_tier` and where it came from as `network_tier_source`:

| `network_tier_source` | Meaning |
|---|---|
| `job` or `session` | Chosen when the job or session was created. |
| `lineage` | Taken from the job or session that started it. |
| `project` | The project's default. |
| `installation` | The installation's default. |

Both are `null` for a job or session created before jobs and sessions had a
network of their own. `GET /api/jobs` does not return them.

The same two reads return `workspace_network_verified_at`: the time the
workspace's [start-up check](security-model.md#the-start-up-check) saw its
network policy in force. It is `null` when the check is switched off, when the
workspace has no pod of its own or is a VM, and when the installation does not
track the start-up stage (`orchestrator.containerStartupStageAuthority.enabled`,
on in the chart's values). SRW records it when it creates a job's workspace; a
session's workspace, an IDE pod and a reattached or restored workspace may
show `null` although their check passed. A workspace that fails the check does
not start: with the
start-up stage tracked, the job or session shows the reason
`network_policy_unenforced` or `network_gate_unreachable`; otherwise the job
fails and its error carries the reason.

A project's default is `network_tier` on `PATCH /api/projects/{id}`. A project
owner may set a network that reaches no more than the installation's default;
an admin may set any network the installation has. `{"network_tier": null}`
clears it, so new work gets the installation's default. Jobs and sessions that
already exist keep their network. `GET /api/projects/{id}` returns the
project's own value, `null` while it follows the installation. With a token,
`PATCH /api/projects/{id}` needs the `admin` scope; a project owner without it
changes the default in the Cockpit's project settings.

## Automations

Everything on the Automations page is also available through the API, which
is useful for setting automations up from a script or keeping a copy of them.

| Request | Does |
|---|---|
| `POST /api/automations` | Creates an automation. Returns `201` and the automation. |
| `GET /api/automations` | Lists your automations. With `?project_id=…`, lists every automation on that project. |
| `GET /api/automations/{id}` | Returns one automation. |
| `PATCH /api/automations/{id}` | Changes the fields you send. |
| `DELETE /api/automations/{id}` | Deletes the automation. Jobs it already started are kept. Returns `204`. |
| `POST /api/automations/{id}/run-now` | Starts a job now. The schedule is not changed. An optional body `{"prompt": "..."}` replaces the stored prompt for this one job. The run counts toward `max_fires_per_day`; once that limit is reached the answer is `409` and nothing is started. For the worker of an officer that is busy the answer is `202` with `queued: true`: the run waits [in line](#start-a-job-later). |
| `POST /api/automations/{id}/live-sessions` | Starts a talk on an automation that answers live sessions, from a page instead of a phone. See [Talk to an automation from a page](#talk-to-an-automation-from-a-page). |
| `POST /api/automations/{id}/pause` | Stops the schedule. |
| `POST /api/automations/{id}/resume` | Starts the schedule again from now. |
| `GET /api/automations/{id}/runs` | Lists the jobs the automation started, newest first, each with its `origin` and, when its expert declares outcomes, the `outcome` it ended with. |

When a scheduled run cannot start, for example because the automation's owner
left its project or its expert no longer exists, the automation keeps its
schedule and its `last_status` says why. `run-now` answers `409` with the same
reason.

A scheduled automation:

```bash
curl -sS -X POST "https://api.example.com/api/automations" \
  -H "Authorization: Bearer $SRW_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
        "name": "Weekly PR summary",
        "cron_expr": "0 8 * * MON",
        "timezone": "Europe/Berlin",
        "expert": "scholar",
        "prompt": "Summarize the pull requests merged last week.",
        "autonomy": "review"
      }'
```

| Field | Meaning |
|---|---|
| `name` | Required. Up to 200 characters. |
| `trigger_type` | `cron` (default): a schedule. `manual`: no schedule; the automation runs when you call `run-now`, which is how another system starts it. `live`: it answers live sessions on a connector, which must be available in the automation's project; otherwise enabling it, or saving it enabled, is refused with `422`. A `PATCH` can switch between `cron` and `manual`. |
| `cron_expr` | Required for a schedule, refused for `manual`. A five-field cron expression, for example `0 8 * * MON`. An invalid expression returns `400`. |
| `timezone` | IANA time zone for the schedule. Default `UTC`. |
| `expert` | Required. A bundled expert name such as `scholar`. |
| `expert_id` | To use an expert you created in the Cockpit, set `expert` to `worker_base` and `expert_id` to its ID. Other combinations are refused with `422`. |
| `prompt` | Required. What each job should do. |
| `autonomy` | `full`, `review` (default), `partial`, `guided` or `dependent`. |
| `config_override` | Settings for each job the automation starts. `{"phases": true}` makes each job plan in phases, for long work; without the key each job follows its expert. A value that is neither true nor false is refused with `422`, and so is `false` on an automation that answers live sessions (`trigger_type: live`). Reads show a credential in `llm.extra_headers` as `***`; sent back unchanged, it keeps the stored value. |
| `job_shape` | The connectors and the workspace of each job, for every trigger type: `{"execution": {"connectors": {"<alias>": {"ref": {"name": "…"}}}}, "workspace": …}`, written as on a [job request](#create-a-job). The connectors you name are the job's whole selection; without `execution` each job gets your default connectors. Leave `workspace` out for the project's default, or send `null` for no workspace. For `trigger_type: live` this decides [how soon the agent answers](#how-soon-the-agent-answers-in-a-live-job). A connector you cannot use is refused with `422` when you save, and a run whose connectors you have lost since is not started (`last_status` says why). For `trigger_type: live` it also takes `voice` and `voice_prompt`: see [Choose the voice of a live job](#choose-the-voice-of-a-live-job). A `PATCH` replaces the whole `job_shape`, so send its other keys again. |
| `project_id` | Runs the jobs in a project. You need at least the editor role on it. |
| `network_tier` | The network of each job the automation starts (see [Network](#network)). Leave it out for the project's default at each run. It is checked when you save the automation and again each time it starts a job; a `PATCH` with `null` removes it. |
| `memory` | The memory of every job the automation starts, by name or ID (see [Memories](#memories)). A `PATCH` with `null` takes it away. On one of an officer's two automations it changes the officer's memory, for both. |
| `enabled` | `false` creates the automation paused. |
| `max_fires_per_day` | Upper limit on jobs per day. Default 100. |

An automation with an expert from the Cockpit checks each time it fires that
you can still use that expert. If you cannot, the run fails instead of
falling back to another expert. To switch a `PATCH` back to a bundled expert,
send `"expert_id": null` with the new `expert`.

### Talk to an automation from a page

An automation that answers live sessions (`trigger_type: live`) is started by
a phone call on its line. A page can start the same talk: SRW starts the
automation's job and answers with the address and the ticket the page
connects its sound with. [Talk to an agent](live-talks.md) describes the same from
the Cockpit, without a page of your own.

The token needs the `live:start` scope. Keep it on your page's server, never
in the page: whoever has it can start talks. Give that server an SRW account
of its own that is an editor in one project only. A page that anybody on the
internet can open needs a limit per visitor in front of this request, because
every talk is a job.

```bash
curl -sS -X POST "https://api.example.com/api/automations/$AUTOMATION_ID/live-sessions" \
  -H "Authorization: Bearer $SRW_TOKEN" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: 5d0c1a52" \
  -d '{"place": "Lobby display", "briefing": "Today: breakfast ends at 10:30."}'
```

```json
{
  "job_id": "0b0f4a4e-…",
  "session_id": "6b1d2c52-…",
  "transport": {
    "type": "websocket",
    "url": "wss://voice.example.com/live-audio",
    "version": 1,
    "ticket": "…"
  }
}
```

| Field | Meaning |
|---|---|
| `place` | Optional, up to 80 characters. Names the device the talk is held at. It is shown with the talk and stands in the job's description, so that a tool can name the right display. |
| `briefing` | Optional, up to 4,000 characters. What the page knows right now, for example the day's plan or the open document. The voice answers from it without looking anything up. It is information for the voice, not instructions, and it is kept with the job's record. |
| `offer` | Only for a line whose voice is GPT-Live (see `live_start` below): the SDP offer of the page's WebRTC connection, with a microphone track in it. |

- You may start a talk where you may use `run-now`: on your own automation or
  as an editor or owner of its project. The job always belongs to the
  automation's owner, and the talk counts toward `max_fires_per_day`.
- Reading a live automation returns `live_start`. `available` says whether a
  page can start a talk on it now, `offer_required` whether the start needs an
  `offer`.
- The ticket opens this one talk's sound. It is valid for a short time and for
  one connection. Do not store or log it.
- With an `Idempotency-Key` header (up to 200 characters) a repeated request
  returns the same job, and the same ticket while no page has connected.
  Without one, every request starts a talk.

#### A line whose voice is GPT-Live

Such a line (`live_start.offer_required`) needs no voice gateway. The page's
sound goes straight to OpenAI, and SRW joins the same talk for the transcript,
the questions to the job, the cost and the end.

**The answer may name a voice gateway all the same**, with a `transport` of the type
`websocket` although the page sent an `offer`. That happens when GPT-Live cannot hold
the talk and the installation's [backup voice](#when-a-voice-fails) takes it. Read
`transport.type` and handle both; your server passes `transport` on as it is. The
client file of this repository
(`cockpit/src/app/core/audio/live-talk-client.ts`) does that.

1. The page opens the microphone, makes an `RTCPeerConnection` with one audio
   track and the data channel `oai-events`, and calls `createOffer()` and
   `setLocalDescription()`. Give it a moment to gather its addresses.
2. Your server sends `localDescription.sdp` as `offer`.
3. The answer's `transport` is `{"type": "webrtc", "sdp": "…"}`. The page calls
   `setRemoteDescription({type: "answer", sdp})` within 30 seconds, and the
   voice greets.

On the data channel the page may send one event, `{"type": "session.close"}`,
which ends the talk. Send it when the page is left, too: OpenAI notices a page
that vanished only after 30 seconds. The page receives
`session.input_transcript.delta`, `session.output_transcript.delta`,
`session.delegation.created` (the voice asks the job) and `error`. It never sees
the voice's instructions. A talk cannot be joined again after a reload.

- The offer holds the network addresses of the visitor. SRW passes it to OpenAI
  and keeps it nowhere. OpenAI sees the visitor's address, because the browser
  connects to it. Where that must not be, use a line with a voice of the
  [voice gateway](voice-gateway.md).
- With an `Idempotency-Key` a repeated request gets the same `sdp` for half a
  minute, as long as it sends the same `offer`. Afterwards it is refused with
  `already_connected`, and the talk goes on.
- The line's driver must know such talks. An older image is refused with
  `webrtc_unavailable` before anything is made: update the driver first.

#### Refusals

A start that is refused answers with `detail.code` and a sentence in
`detail.message`. No job exists then, unless `detail` also has a `job_id`: that
job was created, its voice did not take the talk, and the job ends as failed.
To try again after such an answer or after `fire_limit`, use a new
`Idempotency-Key`. A start without a job does not count toward
`max_fires_per_day` when the voice gateway refused it (for example `busy`).

| Status | `code` | Meaning |
|---|---|---|
| `409` | `not_live`, `automation_paused`, `no_line`, `no_live_voice_model` | The automation takes no talk: it has another trigger, is paused, or its line or the line's voice is gone. |
| `409` | `voice_refused` | The voice the job would speak with cannot be used: it is gone, not shared with the automation's owner, or its model is off, restricted or made for another kind of line. The message names it. |
| `409` | `expert_unavailable` | The automation's expert was deleted, is no longer shared with its owner, or no longer comes with SRW. |
| `409` | `fire_limit` | `max_fires_per_day` is reached. |
| `409` | `busy` | Every place at the voice is taken. Try again later. |
| `409` | `audio_socket_off`, `no_audio_socket` | Talks from a page are off in this installation, or its voice gateway is too old for them. |
| `409` | `offer_required` | The line's voice is GPT-Live and the request had no `offer` with sound in it. |
| `409` | `live_start_running`, `idempotency_key_used`, `live_session_over`, `session_over`, `already_connected` | The request repeats an `Idempotency-Key` whose talk is still starting, never started, is over, or has its page connected. |
| `501` | `webrtc_unavailable` | This GPT-Live line cannot be talked to from a page: its driver's image is too old, or its provider cannot keep the voice's instructions from the page (Azure). The message says which. |
| `502` | `handoff_failed` | The job was created and the voice could not take the talk, or its provider refused it. `detail` has its `job_id` and `session_id`. |
| `502`, `503` | `gateway_refused`, `gateway_failed`, `gateway_unreachable`, `line_not_ready`, `stopping` | The voice gateway or the line's connector did not answer as it should, or SRW is restarting. |

### How soon the agent answers in a live job

The voice speaks at once. Questions it cannot answer itself go to the job's agent,
which joins the talk when the job has started: after about 10 seconds without a
workspace, and after 40 to 60 seconds in our tests when a workspace has to start
first. A question asked before that is not lost: the voice says that the answer
takes a little longer, and the agent answers it when it joins. The voice gives a
question up only when the job is over, or has not joined 90 seconds after the talk
began. It then says that somebody will get back to the caller (the expert's
`live.texts.fallback`), and the report of a job that still runs lists the question
as a follow-up.

A live job gets the project's workspace unless you say otherwise, and SRW does not
follow the expert's `workspacePreference`. For a desk that only answers
questions, ask for no workspace:

| Job request with `live_session` | `job_shape` of a live automation | Manifest of a live Job |
|---|---|---|
| `"workspace": null` | `"workspace": null` | `spec.execution.workspace: null` |

### Choose the voice of a live job

A live job talks with a person: on the phone, or from a page. What the
assistant is and knows (persona, facts, greeting) comes from the job's expert.
Who speaks is a separate choice, so the same desk can be held by different
voices.

A **voice** is an expert with `driver: live` that has only two things to say:

```yaml
driver: live
live:
  engine: {model: gpt-live-1.2, voice: marin}
  prompt: Speak slowly and warmly. One short sentence at a time.
```

| Key | Meaning |
|---|---|
| `engine.model` | Required. The model that hears and speaks. It has the capability `live_voice` in the model catalog: GPT-Live, or a voice installed in the [voice gateway](voice-gateway.md). |
| `engine.voice` | The name of the voice at that model. Leave it out for the model's default. |
| `engine.voice_label` | What people call the voice. It is shown and never sent. |
| `engine.speech_eagerness` | `low`, `medium` or `high`: how soon GPT-Live answers in a pause. Other models ignore it. |
| `prompt` | How the voice speaks, in plain prose. |

Facts, a persona, tools and the other settings of an expert are refused in a
voice, and the answer says where they belong. Create one in the Cockpit or with
a manifest ([example](../examples/manifests/voice.yaml)). Instead of one model a
voice can also name [three](#a-voice-of-three-models).

You name the voice in one of three places, always with the same two values:

| | Job request with `live_session` | `job_shape` of a live automation | Manifest of a live Job |
|---|---|---|---|
| The voice | `voice` | `voice` | `spec.execution.voice` |
| What the voice should know for this job | `voice_prompt` | `voice_prompt` | `spec.execution.voicePrompt` |

- `voice` is the ID or the name of a voice, or a voice written out:
  `{"inline": {"runtime": {"adapter": "srw/v1", "config": {"config": {"driver": "live", "live": {…}}}}}}`.
  A manifest writes `{ref: {name: …}}` or `{inline: …}`. An automation stores
  the ID, so renaming the voice breaks nothing.
- The voice you name takes the place of the `engine` and the `prompt` in the
  expert's live entry, both together. A voice without a `prompt` therefore does
  not speak with the prompt of the one it replaces.
- Without `voice` the expert's own voice speaks (`engine` in its live entry).
  Without that, the installation's voice speaks if it fits the line
  ([Admin → Defaults](#when-a-voice-fails)), and else the model of the line.
- `voice_prompt` stands after the expert's persona and facts. The agent that
  answers the voice's questions reads it too.
- The job runs with the rights of its owner: they need to see the voice and to be
  allowed its model, and the model of the line whoever speaks on it. GPT-Live speaks
  only on a line at OpenAI, and an installed voice only on a line of the gateway it
  is installed in.
- A voice may name another version of GPT-Live than its line. A talk from a page
  has the voice's version, if that model stands at the same provider as the line's
  (a talk uses the line's key). A phone call has the line's version: OpenAI has
  fixed it before SRW gets the call. `voice_warnings` says so in the answer to the
  job and in every read of the automation, and the job keeps it as a note
  (`context.live_session.notes`).
- Of the versions of GPT-Live, take `gpt-live-1.2` for something new. `gpt-live-1`
  is worse at speaking by itself: it left out the greeting, or the sentence that an
  answer takes longer, more often than the later versions in our tests, though SRW
  asks for them in the same words. OpenAI ends it on 1 June 2027. Lines and voices
  that name it go on working until then.
- Persona, facts, `voice_prompt` and `prompt` share 48,000 characters with SRW's
  own rules for the voice.

A voice that cannot speak is refused before a job exists, with `422` (`409` when a
page starts the talk):

```json
{"detail": {"code": "voice_refused", "field": "voice",
            "message": "The voice 'calm-evening' cannot speak: its model 'gpt-live-1.2' is switched off (Admin → Models)"}}
```

`field` is `voice` or `voice_prompt`. A phone call is different, because nobody is
there to read the answer: when an automation's voice stopped working after it was
saved, the installation's [backup voice](#when-a-voice-fails) takes the call. Without
one the call is declined and leaves a failed job, and the automation's `last_status`
says why.

A live Job from a manifest follows the same rules as a job request: the same
refusals, and the same check that its owner may use the model of the line (`403`
with `model.not_allowed`) as well as the voice's.

| Request | What it tells about voices |
|---|---|
| `GET /api/experts?driver=live` | The voices you can use, each with its `engine` and its `scope` (whose it is). `GET /api/projects/{id}/experts?driver=live` lists a project's. Without `driver` neither list has voices in it. |
| `GET /api/experts/{id}` | For your own voice also `uses`: the automations and experts that speak with it. |
| `GET /api/automations/{id}` | `voice_if_none`: who speaks when the automation names no voice. `from` is `expert`, `default` (the installation's voice) or `line`, `name` and `model` say which, and `problem` says why that one cannot speak. |

A save warns when the texts leave no room for a talk in the talking model's
window. The answer then has `voice_warnings`, a list of sentences, and so has every
later read of the expert or the automation. The voice is saved all the same; its
talks are refused with the same sentence until the texts are shorter or another
model is chosen.

A voice that an automation or an expert still names, or that is one of the two
default voices, cannot be deleted, neither as an expert nor as a resource: the answer
is `409`, and `detail.blockers` lists them (`type` is `automation`, `expert` or
`default`). For the same reason an expert in use cannot be turned into a voice, or a
voice into an ordinary expert.

An admin can share a voice with everybody, with the switch **Share with everybody** in
its form (Customize → Voice pipelines) or here: `PUT /api/experts/{id}` with
`{"is_global": true}`, or the same field when it is created. Everybody can choose it
then, and only an admin can change it. Its owner can take it back with `false`, unless
it is a default voice or other people's automations or experts name it; the `409` lists
them in `detail.blockers`. Every other kind of expert, and a voice that should stand in
the shared catalog, is shared with a manifest (`scope: {kind: Catalog, name: shared}`).

#### When a voice fails

An admin can set two voices for the whole installation, in Admin → Defaults or here:

| `kind` | What it does |
|---|---|
| `live_voice` | The primary voice. It speaks where neither the job nor its expert has a voice. |
| `live_voice_fallback` | The backup voice. It goes on when the voice of a talk fails, whoever chose that one. |

```bash
curl -X PUT "https://api.example.com/api/admin/providers/defaults/live_voice_fallback" \
  -H "Authorization: Bearer $SRW_TOKEN" -H "Content-Type: application/json" \
  -d '{"expert": "<id of a voice>"}'
```

Name a stored voice with `expert` or a live voice model with `model`; `{"model": ""}`
clears the setting. A voice that not everybody can use is refused: it must be shared
with everybody (`is_global`), and none of its models may be restricted.
`GET /api/admin/providers/defaults/live-voices` says who the two are, in `problem` why
one of them cannot speak now, and in `backup_helped_7_days` how many talks the backup
had to help. The backup also has `lines`, every line of the installation with `helps`:
`always`, `start` (before the greeting only, for a line at OpenAI) or `never`. `problem`
has the reason, or says that it helps only phone calls or only talks from a page.

The backup speaks with its own `prompt` and with the same persona, facts, greeting and
`voice_prompt` of the job. It takes over

- **before the greeting**, when the voice cannot be used or its engine does not take the
  talk;
- **in the middle of a talk**, on a line of the [voice gateway](voice-gateway.md#a-backup-voice).

The next talk begins with its own voice again. A voice you name in a request is still
refused when it cannot speak, because you read the answer.

A default voice that does not fit a line is passed over there. A line at OpenAI can have
only another GPT-Live voice as its backup, and a line of the gateway only a voice that
its gateway can take, because a line has the key and the address of one of the two. When
there is no backup, when it cannot help or when it fails too, the talk ends and the job
fails with the reasons.

**A talk from a page can begin on another line.** When OpenAI refuses it or does not
answer, or when its line cannot be used, a backup that runs in the voice gateway takes the
talk on a line of the gateway. It is the same start and the same job, which then has that
other line as its connector. For this you need

- a backup voice that is not GPT-Live,
- a line of the voice gateway that the automation's owner may use in its project, with its
  connector running (their own line comes first, then by name; it needs no automation), and
- talks from a page switched on in the gateway (`voiceGateway.audioSocket.enabled`).

The settings of that line count for the talk, for example its longest time. A phone call
stays on the line it came in on, and a talk that has begun at OpenAI stays there: when it
breaks off, start a new one.

The talk's record (`GET /api/jobs/{id}/live-sessions`) then has `backup`:

| Field | Content |
|---|---|
| `since` | When the backup took over in the talk; `null` when it spoke from the start. |
| `stage` | What failed in the talk: `stt`, `llm` or `tts`; `null` when it was the voice as a whole. |
| `reason` | Why the first voice failed. |
| `voice` | The backup: `id`, `name`, and `models` for a voice of three models. |

`voice` beside it is the voice the talk began with, and the talk's cost stays with that
one. The job says the same in `context.live_session.notes`.

#### A voice of three models

> **Experimental**, like talks from a page.

On a line of the [voice gateway](voice-gateway.md) a voice can be put together:
one model hears, one talks, one speaks. Each is a row of the model catalog, at
any provider. `engine` then has three stages instead of `model`; both together
are refused.

```yaml
driver: live
live:
  engine:
    language: en
    stt: {model: whisper-large-v3-turbo-voice, settings: {prompt: "Seaview, half board."}}
    llm: {model: gemma-4-12b-it-voice, thinking: server, temperature: 0.3, max_output_tokens: 300}
    tts: {model: eleven_v4_turbo, voice: 21m00Tcm4TlvDq8ikWAM, voice_label: Rachel, settings: {stability: 0.5}}
  prompt: Speak calmly. One short sentence at a time.
```

| Key | Meaning |
|---|---|
| `stt.model` | Hears. Capability `whisper`. `stt.settings` belong to the format its server speaks: `prompt`, `keywords`, `temperature`, or at ElevenLabs `keyterms`, `no_verbatim`, `temperature`. |
| `llm.model` | Talks. Capability `chat`. `thinking` is `off` (default), `on`, or `server`, which sends nothing about it. `server` is right for a server that already has thinking off, such as llama.cpp with `--reasoning-budget 0`: some models do worse when they are told twice. `temperature`, `top_p`, `top_k` and `max_output_tokens` (300) are sent in the names the model's server expects. A model that takes tools only in OpenAI's Responses format is refused. |
| `tts.model` | Speaks. Capability `tts`. `voice` is the voice's name there, at ElevenLabs its ID. `tts.settings`: `speed`, `instructions`, or at ElevenLabs `stability`, `similarity_boost`, `speed`, `style` and more. |
| `language`, `turn`, `barge_in`, `checking_phrases`, `person_phrases`, `filler`, `hold_phrases`, `failed_turn` … | How the talk is held, as in a [profile of the gateway](voice-gateway.md#configure). |

An address, a key and a file have no place in a voice. They belong to the model's
row in the catalog. What a server is like for a voice stands there too, in
`params_json.live_voice`: `timeout_secs`, `max_talks`, `not_taken`, for a talking
model `note_role` and `prewarm`, for a speaking model `response_format` and
`sample_rate`. `only: true` offers a model in voices and nowhere else.

- **A setting outside its range, or one the format does not have, is refused when
  you save.** The message starts with the field:
  `live.engine.tts.settings.speed: must be a number from 0.7 to 1.2`.
- **A setting this one model does not take is not sent, and the job says so.** The
  row can name more of them in `live_voice.not_taken`, as the request calls them:
  `["chat_template_kwargs"]` keeps the switch for thinking from a server that has it
  off already.
- **The job keeps every setting its talk ran with**, defaults included. Read
  `GET /api/jobs/{id}?include=resolved_config`: `engine` in the live entry of
  `subagents.roster`, and beside it `engine_not_sent`, the paths of the settings
  that were not sent.
- **The keys go from the catalog to the line's gateway** while the talk rings, and
  nowhere else. A changed key counts from the next talk.
- **The gateway must know such voices.** An older one, or a line at OpenAI, is
  refused before a job is made.
- **The cost row counts seconds and has no price**, because the three models are
  billed by their providers in other units. `details.models` names them. The
  resource is `own:` and the voice's name, for which an admin can set a rate.

`GET /api/live/voice-models` tells what a voice can be made of. It takes
`project_id` like `GET /api/models` and shows what you may use:

| Field | Content |
|---|---|
| `stages.stt`, `.llm`, `.tts` | `models`: each with its `format`, `defaults` (what counts when you set nothing), `not_taken` (settings it does not get), `outside` (`true` when its server has a public address, `null` when that is not known) and `problem` (why it cannot be chosen). `formats`: the JSON Schema of the stage for each format. |
| `engine` | The JSON Schema of the settings beside the stages. |
| `sentences` | What the voice says by default, per language. |
| `room` | How long the texts may be: `characters / chars_per_token + reserved_tokens + max_output_tokens` must fit into the model's `context_window`. |
| `gateways` | Each voice gateway with `own_voices` (whether it can take such a voice, `null` when it did not answer) and its installed voices in `models`. Where a voice has an `engine`, you can copy it as a start. `problem` says what is still to choose, `not_copied` which settings of the operator are not in the copy. |

#### Try a voice out before people talk with it

`POST /api/experts/voice-tests` sends sentences a caller might say to the voice's
talking model, several times each, and says for each whether the voice asked the
agent behind it when it had to. Send the voice as it stands in your form; it does not
have to be stored. No job starts and nothing is kept. The test's seconds go on
your account's use at the voice's price (`source` is `live-test`).

```bash
curl -N -X POST "https://api.example.com/api/experts/voice-tests" \
  -H "Authorization: Bearer $SRW_TOKEN" -H "Content-Type: application/json" \
  -d '{"runs": 5, "live": {
        "engine": {"model": "cascade-gpu"},
        "prompt": "Speak slowly and warmly.",
        "test": {
          "knows": {"example": "hotel-en"},
          "situations": [
            {"say": "Do you have a double room on Friday?", "handover": "must",
             "answer": "One is free on Friday, for 143 euros.", "must_say": ["143"]},
            {"say": "Thank you, goodbye.", "handover": "must_not"}
          ]}}}'
```

`live` is the block of a voice: `engine`, `prompt` and `test`. `test` can be stored
with the voice, and `srw apply` and export keep it. It never reaches a job.
An `engine` of three models of its own is tried on any voice gateway of the
installation that can take one, with the models and keys of the catalog.

| Key of `test` | Meaning |
|---|---|
| `knows` | What the assistant is and knows in the test. `{"example": "hotel-de"}` or `hotel-en` is a small hotel that SRW ships. `{"automation": "<id>"}` takes the texts of a live automation of yours, as its job would have them now. `{"persona": …, "facts": …, "greeting": …}` are texts of your own. |
| `situations` | Up to 50 sentences. `say`; `handover` is `must`, `must_not` or `either`; `must_say` and `must_not_say` are words the answer needs or must not have (`143\|one hundred and forty-three` for either); `answer` is what the agent would say. |
| `answers`, `answer` | Prepared answers for what has none of its own, as in [the gateway's `script`](voice-gateway.md#trying-a-voice-out). |

Without `test`, SRW uses the hotel in the voice's language: `engine.language`, or
what the gateway says of an installed voice, and German when nobody says it. With
`knows.example` and no `situations`, the example's own are used.
`GET /api/experts/voice-tests` lists the examples in full.

The answer is a stream of server-sent events (`started`, one `run` per sentence and
run, `finished`), with the fields that the
[voice gateway](voice-gateway.md#trying-a-voice-out) describes. Close the connection to
end the test. A gateway runs one test at a time, for five minutes at most, and a call
that needs the same model server ends it (`finished` with `"reason": "call"`).

With `"mode": "quick"` the voice's servers are asked once each, to see whether they
work and how fast they are: the voice speaks a fixed sentence, the recognition reads
that sound, and the talking model answers it and gets a request it has to hand over.
`runs` and `live.test` have no part in it. The stream has one `step` for each, with
its time or [what went wrong](voice-gateway.md#a-quick-look-at-each-server).

What is tested with situations is whether the voice hands over, and what it says.
Hearing, speed and sound are not part of it (`not_tested`).

For those, talk with it: `POST /api/experts/voice-tests/talk` with the same `live`,
and with `offer` if the voice is GPT-Live. No job starts here either: what the voice
hands over gets one of the prepared answers of `test`, `delay_s` later. The answer
(`201`) is

```json
{"transport": {"type": "websocket", "url": "wss://…", "version": 1, "ticket": "…"},
 "delay_s": 7.0, "max_duration_s": 300}
```

`transport` is used as in
[a talk with an automation](#talk-to-an-automation-from-a-page). Over the gateway's
socket the page is also told how long each turn took
([`timing`](voice-gateway.md#messages-from-the-gateway)). The talk ends when its page
leaves, and after `max_duration_s` at the latest. The talk's seconds are on your
account's use like those of a test in writing.

| Status | `code` | When |
|---|---|---|
| 422 | `voice_refused` | You cannot use a model of the voice, a setting is wrong, or a part of `test.knows` cannot be used. `field` says which: an automation that is gone or not yours is never replaced by the example. |
| 422 | `invalid_test`, `instructions_too_long`, … | The gateway's own reason |
| 409 | `no_text_test` | GPT-Live takes no text. Try it in a talk. |
| 409 | `no_quick_check` | GPT-Live is one model at OpenAI, so there are no three servers to ask. Its key and its speed show only in a talk. |
| 409 | `no_voice_tests` | The voice gateway is older than this. |
| 409 | `no_pipeline` | No voice gateway here can take a voice of three models of its own. |
| 409 | `busy`, `test_running` | Calls have every place, or another test runs. |
| 409 | `offer_required` | A talk with GPT-Live needs the page's `offer`. |
| 501 | `webrtc_unavailable` | The voice's provider would let the page change its instructions. |
| 502 | `talk_refused`, `talk_not_followed` | GPT-Live refused the talk, or SRW could not follow it and ended it. |

A token needs the scope `admin`, the same as for saving a voice.
`GET` needs `jobs:read`.

## Search your sessions

`POST /api/sessions/search` finds sessions by their title and by what the user
or the agent said in them. It needs `chat:read`, and a token that is not
limited to a project.

```bash
curl -sS -X POST "https://api.example.com/api/sessions/search" \
  -H "Authorization: Bearer $SRW_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"query": "invoice \"csv export\"", "limit": 10}'
```

| Field | Meaning |
|---|---|
| `query` | Up to 200 characters. Every word must occur in the title or in some message of the session, in any order and in any case. Words in quotation marks are one phrase. |
| `scope` | `mine` (the default): your own sessions. `others`: everyone else's, for an admin whose token has the scope `admin`; otherwise `403`. |
| `limit` | 1 to 100, 10 by default. |

The answer has `words`, what was searched for in lower case, `sessions`, and
`has_more`. Each session has its `id`, `title`, `user_id`, `project_id` and
`status`, and `match`: the `message_id`, `turn_number`, `role` and a `passage`
of plain text around the first word, or `null` when only the title matched.
`shown_at` is the time of that message, or of the session's newest one.
Sessions with every word in the title come first, then those with every word
in one message, then the rest, each by the newest message.

Tool output, the agent's thoughts, notices and subagents' conversations are
not searched. A search that takes longer than 5 seconds ends with `503` and the
code `session_search_too_slow`.

## Project officers

An officer has two automations. A scheduled wake check reads the project's
sources and records `wake` or `no_wake`. Only a completed `no_wake` leaves
the worker asleep. A failed or cancelled check also asks the worker to run.
While the worker has an unfinished job, new scheduled checks wait.

The former `POST /api/projects/{project_id}/officer/commission` endpoint
returns 410 to authorized callers. Use the project's **Officers** tab or
create a named officer with PUT. Ending a legacy post preserves the session
and job history. It creates no replacement. Review connectors and models
before activating a new officer.

Cockpit creates an active pair with the owner's default connectors. To
review access before either automation runs, send
`PUT /api/projects/{project_id}/officers/{name}` with `If-None-Match: *`
and `{"state":"Held"}`. Open **Officers**, edit each automation's model
and connectors, then choose **Release**.

Use `/api/projects/{project_id}/officers` as the base for these routes.
For a list with the caller's effective `create`, `manage`, `run` and `talk`
permissions, send `GET` with `?include_permissions=true`. The response has
`officers` and `permissions` fields. Omitting the query returns the array alone.
Names have 1–63 lowercase letters, digits or hyphens and start and end with
a letter or digit.

| Request | Result |
|---|---|
| `GET` on the base or `GET /{name}` | List the project's officers or read one, including both automation IDs, latest jobs, next run times and the waiting-run flag. Members with `jobs:read` can read. |
| `PUT /{name}` | Create or replace both configurations in one transaction. Send `If-None-Match: *` for creation only. A duplicate then returns `412`. |
| `POST /{name}/hold` | Pause both automations. Jobs already running continue. |
| `POST /{name}/release` | Enable both automations and schedule their next runs. |
| `POST /{name}/talk` | Open a session as the calling member with the worker's expert, connectors, model, workspace and network. Returns a `thread_id` and requires `chat:write`. Personal memory is read-only here. |
| `GET /{name}/memory` | Read the officer's memory, its source path, availability, limits and current blob. Requires project membership and `memory:read`. |
| `POST /{name}/memory/edits` | Add, replace or remove lines. Requires the editor role in the project and `memory:write` for a token. |
| `DELETE /{name}` | Remove the pair and keep job history and memory. `?memory=delete` removes the memory too. Deleting a single half returns `409`. |

Setup, changes, hold, release and removal require project ownership or an
administrator. A personal access token needs `admin` for those actions.
Setup also requires the `unattended_operations` capability. A body of
`{}` schedules a check every 15 minutes using `centurion-wake` without a
workspace. Its worker uses `centurion` on demand with a virtual
workspace and a daily limit of 48 starts. Existing officers keep their expert.
An edited Catalog Centurion stays as the operator saved it. For a held officer with a custom
schedule and notices, use a body like this one.

```json
{
  "state": "Held",
  "wake": {"schedule": {"cron": "5 * * * *", "timezone": "UTC"}},
  "worker": {"prompt": "Review incoming requests and report what needs attention."},
  "notices": {"woken": false, "still_running_hours": 6}
}
```

Use a half's `automation_id` with the [automation routes](#automations).
A busy worker accepts one waiting run with `202`. A second returns `409`.
The default catch-up window for a check is one interval, capped at seven days.
The worker's daily limit disables the worker and leaves the wake check
enabled. Holding the officer blocks manual runs on both halves.

A half's `connectors` is the exact list. An officer's answer has `warnings`,
a list that is empty when there is nothing to say. The code
`project_knowledge_not_selected` means that the worker's list leaves out the
project's knowledge connector, so the officer cannot read the project's notes
or its charter. The entry has `connector_id`, `connector_name` and a `message`.
The list is saved as you sent it. Leave `connectors` out to use the defaults,
which hold the project's own connectors.

A job writes mail as a draft unless its settings say otherwise. To let the
worker send, set `mailboxes` in its `config`:

```json
{"worker": {"config": {"mailboxes": {"CONNECTOR_ID": {"mode": "autonomy"}}}}}
```

The connector must also allow sending and unattended sending, its owner needs
the grant for that, and every recipient must be on the connector's list.
`{"access": "read"}` in the same place gives a half the mailbox for reading
only, which suits the wake check.

Editors can supply a one-off prompt to the worker. A worker can record
what it handled. The wake check can only read that record. During Talk,
viewers can read the officer's memory, and editors and owners can change it.
The model receives it as a labelled tool result with the source path and
writer. Saved text can come from mail and must be treated as untrusted data.

The officer uses the project's managed knowledge repository. Setup can
provision one for a new project, including a Project created by a manifest.
Both automations wait until it is ready. If the project already uses an
incompatible repository or has older notes awaiting adoption, resolve that
conflict before setting up the officer.

Replies to messages from an ended worker job queue a new worker run. The
server identifies these jobs by `jobs.automation_id` and `jobs.officer_role`;
client context cannot identify an officer. `waiting_run` is true for queued
answers as well as for a run that is due and has not started. An officer does one
run at a time: its answers, the runs asked for from outside while it was busy and
the runs it planned itself each get a run of their own, whichever waited longest
first. All of them wait through a hold or daily limit. The runs are listed under
[`/api/scheduled-jobs`](#start-a-job-later), where they can be changed or
cancelled; up to 100 of them can wait at once. A second request without a prompt
while one waits is not kept twice. For answers, the worker's saved prompt stays intact, followed by delimited
questions and answers. Each run takes up to four answers, with 200 characters
of subject, 2,000 of each of the thread's last three messages before the
answer, and 5,000 of each answer. Remaining
answers wait for another job. Deleted source jobs or messages are skipped.

An officer has one of the project's [memories](#memories), for its wake check
and its worker. A new officer gets one of its own, with the officer's name.
Its answers show it as `memory` and `memory_id`. `PUT` takes `memory`: the
name or ID of a memory of the project, or `null` for none. Leave it out and
the officer keeps the one it has. Removing the officer keeps the memory. A new
officer with the same name does not take it over by itself: the answer is
`409` with the code `memory_name_taken`, and `"memory": "<name>"` goes on with
it.

Check `available` before treating an empty result as an empty memory. For an
edit, send the `blob` from the last read as `base_blob` (use `null` for a new
file). A concurrent change returns `409` with code `stale`. Refresh the note
before retrying.

```json
{"base_blob": null, "operations": [{"op": "add", "text": "Processed mail through message 43."}]}
```

A worker with the `create_job` tool can start an independent job in its
own project. That job uses the project's defaults, can select its own
workspace and connectors, and stays within the network access of both the
project and its creator. Its `creator_job_id` records the issuing job.
Its `parent_job_id` is empty. The origin is `officer` when the officer
worker created it and `job` for another job. Ending the creator leaves
the new job running. It needs its own review when configured for review.

See [Project manifests](../examples/manifests/README.md#project-officers)
for the corresponding `spec.officers` mapping.

## Memories

An expert says how somebody works. A memory says who it is. A session, a job,
an automation or an officer that starts with the memory "Anna" goes on as
Anna: it reads what she wrote down before and adds to it. Without one it is
nobody in particular, which is the default.

Send `memory`, the name or ID, when you [create a job](#create-a-job), an
[automation](#automations), a session (`POST /api/persistent/threads`) or an
[officer](#project-officers). The server stores the ID, so a later rename
changes nothing. A session or job keeps its memory for life, and its answer
shows it as `memory` with `id`, `name` and `deleted`. An unknown name is
refused with `422` and the code `memory_not_found`: starting work never makes
a memory. Only people hand one over. A job that an agent starts has none, and
neither have a job's critic, its subagents and its sub-jobs. The one exception:
an agent can plan a later run of itself, with its own memory
([`as_me`](#start-a-job-later)).

Use `/api/projects/{project_id}/memories` as the base. `{memory}` is a name or
an ID.

| Request | Result |
|---|---|
| `GET` on the base | The project's memories with size, last change and the officers and automations that have them, and what you may do (`permissions`). |
| `POST` on the base | Make one: `{"name": "Anna"}`. `copy_of` starts it with the text of another memory of the project. A taken name returns `409` with `memory_name_taken` and the memory that has it. |
| `GET /{memory}` | Its text, with `blob`, limits and whether you may write. |
| `PATCH /{memory}` | Rename it. |
| `DELETE /{memory}` | Delete it. Refused with `409` and `memory_in_use` while an officer or an automation has it. |
| `POST /{memory}/edits` | Add, replace or remove lines: `{"operations": [{"op": "add", "text": "…"}]}`, with `base_blob` as for an officer. |
| `GET /{memory}/history`, `GET /{memory}/history/{commit}`, `POST /{memory}/restore` | Its changes, one version, and going back to it. |

Every member of the project can read every memory of the project. Editors and
owners make and change them, and work they start writes them. Owners rename
and delete them. In somebody's personal project only that person gets in, an
administrator does not.

A memory is one Markdown file, `memory/{id}/MEMORY.md`, in the project's
managed knowledge repository. Every save is a commit that names the session or
job. Deleting a memory removes the file and its text in SRW. Older versions
stay in the repository's history.

Your own notes are not among them. They go along into your own sessions, in
every project, are shown to nobody else and never reach a job
(`/api/me/memory`).

## MCP connector tools

The [choice of tools](concepts.md#choosing-mcp-tools) applies to every job
and session using the connector. A personal access token needs `jobs:read`
to read a connector and `admin` to browse its server, create it or edit it
through these routes. The usual connector access checks also apply. Only
editors can browse with a saved credential.

### Browse before saving

Send a draft to `POST /api/datasources/mcp-tools`. For example, to list the
tools of a remote HTTP server that requires no authentication, send this body
with your own server URL.

```json
{
  "type": "mcp",
  "connection_url": "https://example.org/mcp",
  "credentials": {"transport": "http"}
}
```

Use `"transport": "sse"` for SSE. For an installed managed server, use its
driver type and the same config and credentials as for creation. SRW starts
a temporary server for discovery. Neither path saves or attaches a connector.
To browse a saved connector, send its `type` and `datasource_id` and include
only the draft changes you want to test. Changing the server address may
require fresh credentials.

On success, `complete` is true and the response contains `managed`,
`retrieved_at` and `tools`. Each tool has a `name`, `description`, `effect`
and `blocked` flag. The list includes names outside the saved selection.
A managed tool marked `blocked` remains subject to its access level. Remote
effects come from the server's hints. If `complete` is false, keep the old
selection and retry. An empty array in an incomplete response tells you
nothing about which names still exist.

### Save or replace the selection

On `POST /api/datasources`, omit `tool_selection` to include all current and
future tools, or supply it alongside the other connector fields. For example,
to allow just two names on the same server, send the following body.

```json
{
  "name": "Research",
  "type": "mcp",
  "connection_url": "https://example.org/mcp",
  "credentials": {"transport": "http"},
  "tool_selection": {"mode": "selected", "names": ["read.item", "search"]}
}
```

Use exact, case-sensitive names from the server, before SRW adds a connector
prefix. Each name must match `[a-zA-Z0-9_.-]{1,128}`. Duplicates and wildcards
are rejected. The selection is limited to 4,096 names and 60 KiB including
space for the revision.

Read `tool_selection.revision` from `GET /api/datasources/{id}`. Include that
revision when replacing the selection with `PUT /api/datasources/{id}`.
For a connector at revision 1, this update disables every server tool.

```json
{"tool_selection": {"mode": "selected", "names": [], "revision": 1}}
```

To restore all current and future tools, use `"mode": "all"` with `"names": []`
and the latest revision. Omitting `tool_selection` on an update preserves it.
On `409 Conflict`, fetch the connector again and reconcile the edits before
retrying. The separate `policy_revision` tracks availability and sharing.
The linked connector manifest mirrors the selection as `spec.toolSelection`.

## Search models for knowledge bases

Admins can read both defaults with `GET /api/admin/providers/embedding`.
To preview the effect of a change, append `?text=notes-model&pictures=photo-model`
or just `?text=notes-model` for text only. A preview makes no model requests.

`PUT /api/admin/providers/embedding` tests only newly selected roles and saves
both defaults in one transaction. Keeping the text model and clearing pictures
makes no model requests. Both fields are required.

```json
{"text": "notes-model", "pictures": "photo-model"}
```

Use `"pictures": null` for text only. For one model, send the same ID twice.
It must have both roles. GET and PUT return the same shape.

```json
{
  "text": "notes-model",
  "pictures": "photo-model",
  "mode": "two",
  "pictures_outside": true,
  "pictures_waiting": 120,
  "notes": {"notes": 2140, "knowledge_bases": 12, "waiting": 5}
}
```

The mode is `text`, `two` or `one`. An unset pin is `null`. The destination
flag is `null` if no picture model is selected or its address cannot be
resolved. For a saved choice, `pictures_waiting` counts picture files still
waiting for a vector across all bases. It is zero when picture search is off
and `null` for a picture preview or an unavailable index or model.

Add `notes.notes` (outdated vectors) and `notes.waiting` (missing vectors) to
get the total remaining notes. `notes.knowledge_bases` counts bases with
outdated vectors. The `notes` object is `null` when the text model or index
is unavailable. For note counts alone, use
`GET /api/admin/providers/embedding/impact?model_id=notes-model`.

The individual endpoints `PUT /api/admin/providers/defaults/embedding` and
`PUT /api/admin/providers/defaults/media_embedding` still accept
`{"model": "model-id"}` or an empty model string to clear the pin.
The catalog row's `params_json.embedding.api` selects `content` (default)
or `messages` for pictures, questions and text. See
[Search in pictures](models.md#search-in-pictures) for the test and recipes.

## Knowledge bases

A project keeps Markdown notes, pictures and other files in a Git repository.
You can also connect other repositories for reading. Both are knowledge
bases. Their routes start with `/api/knowledge`. Use the project ID for a
project's knowledge base and the connector ID for a connected one.

| Request | Does |
|---|---|
| `GET /api/knowledge/bases` | Your knowledge bases, with your `role` in each. |
| `GET /api/knowledge/bases/{id}` | Index state, note counts by type, status and tag, and [size limits](#store-a-file). |
| `GET /api/knowledge/bases/{id}/notes` | Its notes, filtered and sorted. |
| `GET /api/knowledge/bases/{id}/notes/{note}` | [One note](#a-note) with its text. Add `?include=targets` for its links or `?commit=…` for an earlier version. |
| `GET /api/knowledge/bases/{id}/notes/{note}/versions` | [The note's history](#history-and-undo), newest first. |
| `GET /api/knowledge/bases/{id}/deleted` | Deleted notes you can bring back. |
| `POST /api/knowledge/bases/{id}/notes` | [Create a note](#write-notes). |
| `PATCH`, `DELETE /api/knowledge/bases/{id}/notes/{note}` | [Change, move or delete a note](#write-notes). |
| `POST /api/knowledge/bases/{id}/notes/{note}/restore` | [Bring back a deleted note or an earlier version](#history-and-undo). |
| `GET /api/knowledge/bases/{id}/files` | [List files](#list-and-read) in the knowledge folder, optionally by `path_prefix`. |
| `GET /api/knowledge/bases/{id}/files/{path}` | Read [files and pictures](#files-and-pictures), also at `?commit=…`. |
| `PUT /api/knowledge/bases/{id}/files/{path}` | [Store the exact bytes](#store-a-file). |
| `PATCH`, `DELETE /api/knowledge/bases/{id}/files/{path}` | [Move or delete a file or note](#move-delete-and-undo). |
| `POST /api/knowledge/search` | Search one, several or all of your knowledge bases. |
| `GET /api/knowledge/bases/{id}/changes` | [What changed](#follow-changes) since you last asked. |
| `POST /api/knowledge/bases/{id}/changes` | [Make several changes in one commit](#several-changes-at-once). |
| `POST /api/knowledge/bases/{id}/reindex` | Look at the repository now. Needs `knowledge:write`. |

Reading needs `knowledge:read`, everything that changes something
`knowledge:write`. Project members can read the notes and files. Editors
and the owner may change them. Connected knowledge bases can only be read. One
you cannot reach answers `404`, as if it did not exist.

### Try a change and undo it

Use Bash, curl and jq. Set `SRW` to the server address without a trailing
slash, `KB` to the project ID and `TOKEN` to a token with `knowledge:read`
and `knowledge:write`. Use a test project where the ID `soup` is free.
This creates a note and leaves it in the project with its original text.

```bash
set -euo pipefail
api="$SRW/api/knowledge"
notes="$api/bases/$KB/notes"
note="$notes/soup"
headers=(-H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json")

created=$(curl -fsS "${headers[@]}" "$notes" \
  -d '{"id":"soup","title":"Soup","body":"Chop the carrots.\nAdd water.\n"}')
first=$(jq -er '.version' <<< "$created")

changed=$(curl -fsS "${headers[@]}" -X PATCH "$note" -H "If-Match: \"$first\"" \
  -d '{"edits":[{"old":"Add water.","new":"Add stock.","whole_line":true}]}')
current=$(jq -er '.version' <<< "$changed")

# Try to replace the text using the first version. Expect a conflict.
curl -sS "${headers[@]}" -X PATCH "$note" -w '\n%{http_code}' \
  -d "{\"version\":\"$first\",\"body\":\"Add herbs.\"}" |
  jq -ers 'select(.[1] == 412 and .[0].detail.code == "version_changed") |
           .[0].detail.note.body'

curl -fsS "${headers[@]}" "$api/search" \
  -d "{\"bases\":[\"$KB\"],\"query\":\"stock\",\"mode\":\"words\"}" |
  jq -er '.hits[] | select(.note.id == "soup") | .snippet'

history=$(curl -fsS "${headers[@]}" "$note/versions")
jq -r '.versions[] | [.at, .change] | @tsv' <<< "$history"
original=$(jq -er --arg first "$first" \
  'first(.versions[] | select(.version == $first) | .commit)' <<< "$history")

curl -fsS "${headers[@]}" "$note/restore" \
  -d "{\"commit\":\"$original\",\"version\":\"$current\"}" |
  jq -er '.body'
```

The first replacement changes just the second line. The next request
gets `412` because `first` is out of date. The last request brings back
“Add water.” It checks `current` so it will stop if someone edited the
note again.

### A note

```json
{
  "id": "summer-party",
  "kb_id": "0b0c…",
  "path": "knowledge/family/summer-party.md",
  "title": "Summer party",
  "type": "plan",
  "type_derived": false,
  "status": "active",
  "superseded_by": null,
  "description": "What we need and who comes",
  "tags": ["family"],
  "aliases": [],
  "properties": {"type": "plan", "tags": ["family"], "due": "2027-06-12"},
  "body": "# Summer party\n\n…",
  "version": "aba1b18f84b1…",
  "created_at": null,
  "modified_at": "2026-12-25T10:00:00+00:00",
  "links": {"out": 2, "in": 1, "open": 0},
  "index": {"text": "ready", "embedding": "ready"},
  "access": {"can_edit": true, "can_delete": true}
}
```

- `body` is everything below the header of the file, unchanged.
- `properties` is the file's whole header, with every field as it is written
  there. `status` and `type` beside it are what SRW understands: a file with
  `status: proposal` reads `"status": "active"` and
  `"properties": {"status": "proposal"}`. `type_derived` is true when the file
  names no type and SRW took it from a tag or the folder.
- `version` changes when the file's contents change. Moving it can leave
  `version` the same.
- `modified_at` is when the file last changed in Git, not what its header says.
  In a connected knowledge base it is the date in the header, or when SRW first
  saw the note.
- `index.embedding` is `ready`, `pending`, `failed` (with `error` and
  `next_attempt_at`), or `off` when the installation has no embedding model. A
  note is found by its words as soon as it is stored, and by its meaning once
  this is `ready`.
- `include=links` adds `outgoing` and `incoming` for links between notes.
  The index counts each target once per note, even if you link to it
  several ways.
  `unresolved` lists the targets of [links](#how-links-work) that lead to
  no note, as written, without the heading or label.

On `GET …/notes/{note}`, `include=targets` adds the links in the body
that stay in the knowledge folder. You can ask for both views with
`?include=links&include=targets`. Here is part of an answer.

```json
{
  "targets": [
    {"ref": "../pics/bowl.png", "embed": true, "markdown": true, "kind": "file",
     "path": "knowledge/pics/bowl.png", "id": null, "version": "aba1…", "size": 48213},
    {"ref": "soup", "embed": false, "markdown": false, "kind": "note",
     "path": "knowledge/recipes/soup.md", "id": "soup", "version": "4daa…", "size": 812},
    {"ref": "gone.png", "embed": true, "markdown": false, "kind": null,
     "path": null, "id": null, "version": null, "size": null}
  ]
}
```

`ref` keeps the spelling in the text, without a label, width, title,
angle brackets or `#…`. For `[[soup#Salt|the soup]]` it is `soup`.
`embed` is true for `![…](…)` and `![[…]]`. `markdown` distinguishes
Markdown from wiki links. The same text can find different files in the
two forms.

Targets appear in text order, once per combination of `ref`, `embed` and
`markdown`. A wiki link and a Markdown link get separate entries even if
they lead to the same file. Links in code, links to a heading
alone and addresses such as `https:` and `mailto:` are left out.
SRW [looks up](#how-links-work) each destination in Git now. A missing
target has `null` for all five fields from `kind` through `size`.
A connected knowledge base gives `501 not_supported_here`. Combining
`include` with `commit` gives `422 invalid_parameter`.

### List notes

| Parameter | Meaning |
|---|---|
| `type`, `status`, `tag` | Only these. Each can be repeated. `tag_mode=all` asks for notes with all the tags instead of any. |
| `path_prefix` | Only notes whose path begins with this, for example `knowledge/recipes/`. |
| `modified_after`, `modified_before` | Only notes changed since, or before, this time. |
| `property.<name>` | A header field with this value, or a list that holds it: `property.course=starter`. |
| `property.<name>.gte`, `.lte` | A range: `property.due.lte=2027-01-31`. Numbers are compared as numbers and everything else as text, so write the dates of a field in one form. |
| `property.<name>.exists` | `true` or `false`. |
| `sort`, `order` | `modified_at` (the default, newest first), `created_at`, `title`, `path` or `property.<name>`; `asc` or `desc`. Notes without the value come last. |
| `include` | `body`, `links`, or both with a comma. Without `body` each note has the first 300 characters as `preview`. |
| `limit`, `cursor` | 50 notes by default, at most 500. Send the answer's `cursor` with the same filters for the next page; it is `null` on the last one. |

The answer has `notes`, `total`, `cursor`, and `unknown_properties`: fields you
asked for that no note has, which is usually a typing error. A parameter that
does not exist is refused with `422`.

```bash
curl -G "$SRW/api/knowledge/bases/$KB/notes" -H "Authorization: Bearer $TOKEN" \
     -d tag=family -d property.due.lte=2027-01-31 -d sort=property.due
```

### Search

```bash
curl "$SRW/api/knowledge/search" -H "Authorization: Bearer $TOKEN" \
     -H "Content-Type: application/json" \
     -d '{"query": "how do we renew certificates", "limit": 5}'
```

| Field | Meaning |
|---|---|
| `query` | What to search for. |
| `mode` | `hybrid` (the default) by meaning and words, as SRW's agents search; `words`; `exact` for a text and `regex` for a regular expression, both line by line and in any upper or lower case. |
| `kind` | `"note"`, `"file"` or a list of these. Leave it out to search both. |
| `bases` | IDs of the knowledge bases to search, at most 16. Leave it out for all of yours. |
| `type`, `status`, `tag`, `tag_mode`, `path_prefix`, `modified_after`, `modified_before` | As for the list. Without `status` only active notes are searched. |
| `properties` | Header fields: `{"course": "starter", "due": {"lte": "2027-01-31"}}`. |
| `limit` | 20 by default, at most 50. |
| `context` | Neighbouring lines for `exact` and `regex`, 1 by default. |

Each entry of `hits` has the `note` without its text. For `hybrid` and `words`
it also has the `score`, the `section` and a `snippet`; for `exact` and `regex`
the `line` in the file, its `text`, and the lines `before` and `after`. Those
two also answer `total`, the number of matching lines, and `matching_notes`.
Files do not contribute to either count.

The `files` list holds up to five results alongside the notes. With
`"kind": "note"` it is empty. With `"kind": "file"`, `limit` applies to files,
`hits` is empty and only the picture model can receive the question.

* In `words` and `hybrid` modes, SRW looks for words in paths and link labels.
  It recognises English and German word forms and ignores stop words in
  either language. A name or label match needs at least half the remaining words.
  In a files-only search, one word is enough, except for pictures when
  the model compared what they show. More matching words rank
  first, then rarer words, then newer files.
* In `hybrid` mode, a configured picture model also finds JPEG, PNG, GIF
  and WebP files by what they show. Only pictures indexed with the current
  model and settings qualify. Combined searches apply the picture model's
  **Lowest score** (`min_score`, a cosine similarity) to these matches.
  A files-only search includes the nearest pictures even below that score.
* SRW combines the two rankings by adding `1 / (60 + rank)` for each list
  where a file appears. Ranks start at 1. Two paths to the same picture
  count separately.
* In `exact` and `regex` modes, SRW compares the text or pattern with each
  label and the path below `knowledge/`, ignoring case.
* Files count as active. A type, tag or header filter excludes them.
  Folder and date filters apply. Connected bases have no file results.

Each file gives `path`, `version`, `size` and `kind` as in the
[file list](#list-and-read), plus `kb_id`, `media_type` from the extension,
`modified_at` (or `null`), a `score` for ordering files and `links`.
This score comes from the combined ranks and cannot be compared to `min_score`.
`links.in` counts the notes that show it. `links.incoming` lists up to ten
of them, active notes first, each with `id`, `title` and `label` (or `null`).
Use `GET /api/knowledge/bases/{kb_id}/files/{path}` to read the current file.
Search and links reflect the last index update.

`mode`, `notice` and `pending` describe the note search. When meaning is
unavailable, `mode` is `words` and `notice` says why. `pending` counts the
notes that cannot be found by meaning yet.

The answer always includes `files_notice` and `pending_files`.
`files_notice` is normally `null`. It explains when the picture model
did not answer and only names and labels were searched, or when the model
has no lowest score. Both models have five seconds together to embed the
question. When they are the same model, SRW asks once.
`pending_files` counts picture paths within the selected bases and filters
still waiting for a vector, regardless of the query words. It excludes
permanent failures. Without a picture model the notice is `null` and the
count is zero.

### Write notes

Create a note with `POST …/notes`:

```bash
curl "$SRW/api/knowledge/bases/$KB/notes" -H "Authorization: Bearer $TOKEN" \
     -H "Content-Type: application/json" \
     -d '{"title": "Summer party", "body": "- [ ] Invite the neighbours\n",
          "type": "plan", "tags": ["family"], "properties": {"due": "2027-06-12"}}'
```

Only `title` is needed. `body` is stored as you send it. `type`, `status`,
`description`, `tags`, `aliases` and `superseded_by` are fields SRW understands;
everything else goes into `properties`. The note's id is made from the title and
its file is `knowledge/<id>.md`, unless you send `id`, `folder` or `path`. If a
note has that id, the answer is `409 id_exists` with that note in
`detail.note`. A note that is archived or superseded does not hold its title:
the new one gets an id of its own.

Change a note with `PATCH …/notes/{note}`. Send only what should change:

| Field | Meaning |
|---|---|
| `title`, `type`, `status`, `description`, `aliases`, `superseded_by` | Set it. `null` removes the last three. |
| `tags`, or `tags_add` and `tags_remove` | Replace all tags, or add and remove some. |
| `properties` | Set your own fields; `null` removes one. Fields you do not name stay. |
| `edits` | A list of `{"old": …, "new": …}`. `old` must stand in the text once; `"all": true` replaces it everywhere. With `"whole_line": true` both are complete lines, and an empty `new` removes the line. |
| `append`, `prepend` | Text for the end, or for the place below the title, on lines of its own. With `section`, the name of a heading, it goes there. |
| `body` | Replace the whole text. Needs `version`. |
| `path` or `folder` | [Move the note](#move-or-rename-a-note). Give a new file name with `path` or keep the name with `folder`. |
| `update_links` | On a move, update links to keep them pointing to the same files. The default is `true`. |
| `version` | Change the note only if it still has this version. |

When you change the title and edit or replace the body, SRW updates the
`title:` line if there is one. If the title came from the first `#` heading
and the new body still begins with that heading, SRW renames it there.
Otherwise SRW adds a `title:` line and keeps your new body exactly as sent.

All of it is applied together or not at all, to the newest text. What somebody
else changed since you read the note stays. To tick an item in a list, say just
that:

```json
{"edits": [{"old": "- [ ] Milk", "new": "- [x] Milk", "whole_line": true}]}
```

If the line reads like that already, the answer is success with
`"already_applied": true`.

**The version you read.** Replacing the whole `body` needs `version`, or the
header `If-Match`. If the note has another version by now, nothing is written,
and the answer is `412 version_changed` with the current note in
`detail.note`: apply your change to it and send it again. `"*"` replaces
whatever is there. You can name a version with any other change too.
An empty `version` gets `422`.

**The answer** is the note as it is afterwards, also for a token that has only
`knowledge:write`, with `commit`, `previous_version`, `repeated` and
`already_applied`. `moved_from` is the old path or `null` if the note stayed
where it was. `links_updated` lists the other files whose links changed.
SRW writes to Git first. The index can still be catching up, especially
after a change to many files. SRW does not wait for embeddings.
When the repository does not answer, it is `503 storage_unavailable` with
`Retry-After`, and the message says whether the change may have been made. SRW
does not try it again later on its own.

`DELETE …/notes/{note}` deletes a note, with `If-Match` only if it still has
that version. You can [bring it back](#history-and-undo).

**Only the project's owner** may add or remove the tags `ready` and
`parallel-safe`, which release a ticket for work, and change or delete the
charter. Others get `403 owner_only`. An editor can move a note even when
that updates a link to it in the charter or in a `ready` ticket.

#### Move or rename a note

To rename `knowledge/recipes/soup.md` and put it in another folder, send

```bash
curl -X PATCH "$SRW/api/knowledge/bases/$KB/notes/soup" \
     -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
     -d '{"path": "knowledge/menus/Pea soup.md"}'
```

Send `{"folder": "knowledge/menus"}` instead to keep `soup.md`. You can
change the note in the same request. A move alone needs no `version`.
The note keeps its ID. SRW adds an `id:` line to the header if the new
file name would change it, creating the header if needed.

Changing only the case of the name is a move. Giving the current path
changes nothing. A file already at the new path means `409 path_exists`.
Use a [note path](#files-and-pictures). Dots are fine, as in `pie.v2.md`.
Leave `[`, `]`, `#`, `^` and `|` out of every part of the new path,
including the folders. A name ending in `.md.md` is also refused
(`422 invalid_path`). Giving both `folder` and `path`, or `update_links`
without a move, gets `422 invalid_parameter`.

The move and all link edits go into one commit, on Gitea and GitHub alike.
The answer includes these fields if the move also changed a party plan and
the list of recipes in `index.md`.

```json
{
  "id": "soup",
  "path": "knowledge/menus/Pea soup.md",
  "moved_from": "knowledge/recipes/soup.md",
  "links_updated": [
    {"id": null, "path": "knowledge/index.md", "version": "148b…"},
    {"id": "party", "path": "knowledge/party.md", "version": "eb73…"}
  ]
}
```

Each entry gives the file's new `version`. Its `id` is `null` for a file
that is not a note. `links_updated` leaves out the moved note itself.
With `"update_links": false`, a single move leaves all links alone,
including those in the moved note. A commit can change at most 500 files.
The old and new paths each count as one. If you get `422 too_many_files`,
the message gives the count. You can move the note alone with
`"update_links": false` and fix the links yourself.

#### How links work

SRW looks for a target in this order and stops at the first match. It
ignores case and treats equivalent Unicode spellings alike.

1. **Path.** For a `[[target]]` with a slash and for every Markdown link,
   SRW tries a path relative to the file containing the link, then a path
   from the repository root (`knowledge/…` or `/knowledge/…`), then one
   from the knowledge folder. A path in `[[…]]` can also be the last part
   of just one file's path. If a Markdown path misses, SRW tries
   the file name alone. Without `.md` at the end it finds only files that
   are not notes. A path that leads outside the knowledge
   folder is never looked up by name or changed. For example, `../docs/pie.md`
   in `knowledge/party.md` stays as written when you move `knowledge/pie.md`.
2. **File name.** Leave off `.md`. Other dots are part of the name, so
   `[[pie.v2]]` can point to `pie.v2.md`. If several names match, SRW
   prefers a file in the linking file's folder or below it, then the shortest
   path, then the first in alphabetical order. An exact match of upper and
   lower case gets no preference.
3. **ID.** The target is a note's ID.
4. **Alias.** Exactly one note lists the target in its header's `aliases`.

For the move above, these are links in `knowledge/party.md` before and
after. Suppose the note has the alias `starter`.

```text
Before                                    After
[[soup]]                                  [[Pea soup]]
[[soup#Stock|Base]]                       [[Pea soup#Stock|Base]]
[[soup\|Base]]                            [[Pea soup\|Base]]
![[recipes/soup]]                         ![[menus/Pea soup]]
[[knowledge/recipes/soup.md]]             [[knowledge/menus/Pea soup.md]]
[[starter]]                               [[starter]]
related: [soup]                           related: [Pea soup]
[Base](./recipes/soup.md#Stock "Soup")    [Base](./menus/Pea%20soup.md#Stock "Soup")
[Soup](<recipes/soup.md>)                 [Soup](<menus/Pea soup.md>)
```

SRW checks Markdown files under `knowledge/`, including `index.md`,
`log.md` and files with unreadable headers. It can repair a link in an
existing file even when its name would be refused for a new file.
It updates links to the note, links in the note itself and links that
would otherwise point to the wrong
file because of the new name. For example, a picture beside the old file
stays there. In the moved note, `![Bowl](bowl.png)` becomes
`![Bowl](../recipes/bowl.png)`. Links to other files, such as `[[bowl.png]]`,
use the path and name rules but do not count as links between notes.

SRW leaves a link alone if it still finds the same file by the same rule
or an earlier one. It updates a path that would now work only by file
name, and a file name that would now work only as an ID, as with `[[soup]]`
above. If the new name alone would be ambiguous, SRW gives the path from
the knowledge folder.

Relative Markdown links must also work in other programs. If you rename
`bowl.png` to `Bowl.png`, an exact link `![Bowl](bowl.png)` becomes
`![Bowl](Bowl.png)`. The wiki link `![[bowl.png]]` still works as written.
Moving a different file leaves an existing case mismatch alone.

SRW can also repair a link that worked only by name. For example,
`[Soup](./soup.md)` in `knowledge/menus/list.md` can find
`knowledge/recipes/soup.md` by name. If you rename the recipe to
`knowledge/recipes/stew.md`, the link becomes `[Soup](../recipes/stew.md)`.
Paths starting with `/` or `knowledge/` keep that start. SRW keeps headings,
labels, titles, `.md`, angle brackets and percent encoding where used.
It reads escaped punctuation such as `bowl\(new\).png` and accepts titles
in single quotes, double quotes or parentheses.
It changes no other text or line endings.

In the header, SRW updates links in `related` (including bare names) and
in your own fields. It never rewrites links in `id`, `title`, `type`,
`description`, `tags`, `status`, `superseded_by`, `aliases`, `created`,
`modified`, `updated`, `ready_at`, `job` or `branch`. A value shared by
several fields through a YAML anchor stays as it is. If a link edit would
spoil the YAML or change another value, the header stays as it was.

SRW leaves unresolved links, links within a page (`[[#Stock]]` or `#Stock`)
and external addresses (including `mailto:` and `//…`) alone. It never
changes a link in inline code or a fenced code block. Four spaces or a
tab at the start of the text or after a blank line also mark code, except
in lists and quotes. When the indentation is unclear, SRW treats it as
text. The index counts examples, so one can show up in `unresolved`
after a move. Link repair skips files with NUL bytes, a picture signature
or invalid UTF-8, even with a Markdown name.

#### Repeat a write safely

When a connection breaks, you cannot know whether the change was made. Send an
`idempotency_key` of your choice when you create, change, move or restore a
note, move a file or send a batch. If you lose the answer or get
`503 storage_unavailable` saying the change may have been written, send
the same request with the same key. If the change already landed, you get
its answer with `"repeated": true`. Using a new key can apply the change twice.
The same key with another request gets
`409 idempotency_key_reused`. A key belongs to your user and is kept for 30
days. A single delete needs none. The second one answers `404`.

Use 1 to 200 characters for the key. `message` sets the commit message
(up to 2,000 characters). SRW adds lines that say which account made
the change and how.

#### Several changes at once

Send 1 to 200 operations to `POST /api/knowledge/bases/{id}/changes`.
For example, move a recipe and add an ingredient to the shopping list.

```json
{
  "message": "Plan the party menu",
  "idempotency_key": "party-menu-1",
  "operations": [
    {"op": "update", "id": "pie", "path": "knowledge/recipes/apple-pie.md"},
    {"op": "update", "id": "shopping", "append": "- [ ] Flour"}
  ]
}
```

SRW applies the operations in order. Each sees what the earlier ones did.
You can create a note and then edit it, or move it and then change its
text. A `version` always names what you read **before the batch**. If you
append to a note and then replace its `body`, give the version you read
before the append. The usual rules for replacing a whole text still apply.
If another note takes the old path, use that note's original version
for an operation at that path. Moving a file to its own path leaves
the other operations in a chain unchanged.

| `op` | What to send |
|---|---|
| `create` | The fields for [creating a note](#write-notes), including `title`. |
| `update` | The note's `id` and the fields for `PATCH`. Use `path` or `folder` to move it. |
| `delete` | The note's `id` and, if you want to check it, `version`. |
| `restore` | The original `id` and the [restore fields](#history-and-undo). Use `as_id` for a copy's new ID. |
| `put_file` | `path` and the whole file as UTF-8 `text`. Give its `version` or `"*"` to replace it. Without a version you can create a file or resend identical bytes for a file other than a note. |
| `delete_file` | `path` and an optional `version`. |
| `move_file` | `path`, `to` and optionally `version` and `update_links`. You can also move a note by path. |

The [file rules](#files-and-pictures) apply. A JSON batch carries text only.
Upload pictures with `PUT` first. You can then move a picture and a note
that shows it together. SRW updates the link for their final paths.
You can chain moves. To swap two files, move the first to the second's
path and the second to the first's path in the same batch. To swap
notes, move one to a free temporary path first.

```json
{
  "operations": [
    {"op": "move_file", "path": "knowledge/pics/bowl.png", "to": "knowledge/menu/bowl.png"},
    {"op": "update", "id": "soup", "folder": "knowledge/menu"}
  ]
}
```

Give `message` and `idempotency_key` once for the whole batch. Use only
`true` or `false` for `dry_run` and `update_links`. Other values, unknown
operations and unknown fields get `422`. All changes go into one commit
or none do. The limit of 500 files includes files whose links change.

The total size written or moved in one commit may be at most 50 MB or
the installation's file limit, whichever is larger. This includes link
edits. The JSON body may be up to twice that limit, including whitespace
and escapes. Exceeding either limit gives `413 commit_too_large` for the
whole batch. Split it into several batches.

SRW updates links once, in the final texts, using the names from before
the batch. Each move has its own `update_links`. If you move the menu
with `false`, that move leaves links to and from the menu alone. If you
also move the pie recipe with `true`, SRW updates links to the recipe
even in the menu. `links_updated` leaves out the notes and files moved in
the batch.

Here is the answer if the move also changed a link in `party.md`.

```json
{
  "commit": "8fc251949677d7e3a58f6ef427cb6035bf92fb88",
  "dry_run": false,
  "repeated": false,
  "pending": false,
  "results": [
    {
      "op": "update", "id": "pie", "path": "knowledge/recipes/apple-pie.md",
      "version": "4daa…", "previous_version": "27f1…",
      "moved_from": "knowledge/pie.md", "already_applied": false
    },
    {
      "op": "update", "id": "shopping", "path": "knowledge/shopping.md",
      "version": "cf52…", "previous_version": "11c8…",
      "moved_from": null, "already_applied": false
    }
  ],
  "links_updated": [
    {"id": "party", "path": "knowledge/party.md", "version": "031a…"}
  ]
}
```

You get one result per operation, in order. Several operations on the same
note show its final state. A deletion has `"version": null`. For a file
that is not a note, `id` is `null` and the result includes `size` in bytes.
If nothing changed in the end, `commit` is `null`. When `pending` is true,
the note index may still be catching up. A commit of files alone returns
without waiting for the index to record the new Git head.

To check the batch first, add `"dry_run": true` beside `operations`. You
get the same checks and results with `"commit": null`. Nothing is written
and the key stays unused. Leave out `dry_run` to make the changes.

**If the batch is refused**, nothing is written. For example, suppose
`jam` is missing and `knowledge/party.md` is taken. You send

```json
{
  "operations": [
    {"op": "update", "id": "jam", "append": "Add sugar."},
    {"op": "delete", "id": "jam"},
    {"op": "update", "id": "pie", "path": "knowledge/party.md"}
  ]
}
```

You get `422 operations_refused`.

```json
{
  "detail": {
    "code": "operations_refused",
    "message": "Some operations cannot be applied",
    "errors": [
      {
        "index": 0, "status": 404, "code": "not_found",
        "message": "There is no note 'jam' in this knowledge base"
      },
      {
        "index": 2, "status": 409, "code": "path_exists",
        "message": "There is a file at knowledge/party.md already",
        "path": "knowledge/party.md"
      }
    ]
  }
}
```

`index` starts at zero. Each error gives the status, code and message of
the single request, without the current note. SRW skips later operations
on a note or path it already refused. That is why the delete has no entry.

**Known limits.** A link someone adds while you move a note can stay
unresolved. So can a link to a name that exists only between two operations
in a batch. If two notes swap paths, the [change feed](#follow-changes)
lists both as `changed` with `moved_from` set to `null`.

### Files and pictures

A project's knowledge base holds everything under `knowledge/` in its Git
repository. A **note** ends in `.md`, except for `index.md` and `log.md`.
Everything else is a **file**, including those two names, `Photo.MD`, pictures
and PDFs. You can use the file routes for both. Notes keep their [write
checks](#write-notes), including the owner's rights. A connected knowledge
base answers `501 not_supported_here` on these routes.

#### Show a picture in a note

Set `SRW` to the server address, `KB` to the project ID and `TOKEN` to a
token with `knowledge:write:<id>` for that project. Start with a local
`bowl.png` and unused names for the picture and note.

```bash
base="$SRW/api/knowledge/bases/$KB"
auth="Authorization: Bearer $TOKEN"

curl --fail-with-body -X PUT "$base/files/knowledge/pics/bowl.png" \
     -H "$auth" -H 'If-None-Match: *' -H 'Content-Type: application/octet-stream' \
     --data-binary @bowl.png

curl --fail-with-body "$base/notes" -H "$auth" -H 'Content-Type: application/json' \
     -d '{"id":"soup","title":"Soup","path":"knowledge/recipes/soup.md",
          "body":"![Bowl](../pics/bowl.png)\n"}'

curl --fail-with-body "$base/notes/soup?include=targets" -H "$auth"

curl --fail "$base/files/knowledge/pics/bowl.png" -H "$auth" -o copy.png
```

The [target](#a-note) gives the full `path`, `knowledge/pics/bowl.png`.
Append it to `/files/` to fetch the picture. Encode each path part for a URL,
for example `red%20bowl.png` for `red bowl.png`.

#### List and read

`GET /api/knowledge/bases/{id}` reports picture indexing in `index.files`.
For a project it gives file and picture counts (`total`, `pictures`), the
numbers of pictures `ready`, `pending` and `failed`, and the picture model
settings. `embedding` is `on` or `off`, `model` is the label or `null`, and
`outside` is a boolean or `null` when the destination is unknown or unset.
For a connected knowledge base `index.files` is `null`.

`GET …/files` lists the contents of the knowledge folder in Git. Use
`?path_prefix=knowledge/pics/` to narrow the list. The answer has `total` and
`files`. Each entry gives `path`, `size` in bytes, `version` (the Git blob ID)
and `kind` (`note` or `file`). For notes, `note_id` gives the last indexed ID
or `null`. Check `pending` before using it. While `pending` is true the index
has yet to see this version. If the index skipped it, `error` says why.
Add `?include=links` to see which notes show each entry of kind `file`.
Its `links` field has the same form as in [search](#search).

Picture entries also have an `index` object. Its `embedding` is `ready`,
`pending`, `failed` or `off`. Its `error` gives the reason for a failure
or is `null`. A new picture in Git can be `pending` before the index has
seen it. HEIC and SVG files report `failed` without a model request.

`GET …/files/{path}` returns the exact bytes, even for a note with a broken
header. SRW checks that the bytes match the version in Git. Add `?commit=<id>`
with the full Git commit ID for the bytes at that path in an earlier commit.
An incomplete or malformed commit ID gives `422 invalid_parameter`.
An unknown commit or a missing file gives `404 not_found`. A symlink can
appear in the list, but reading it gives `422 invalid_path`. Submodules are
absent and give `404`. You can read a file pushed with Git up to 100 MB.
Above that you get `413 file_too_large`.

The `ETag` is the version in double quotes. Send it back in `If-None-Match`
to get `304` with no body if it still matches. A list of tags, weak tags
(`W/`) and `*` also work.

| Content | `Content-Type` | `Content-Disposition` |
|---|---|---|
| PNG, JPEG, GIF or WebP, identified by the first bytes | `image/png`, `image/jpeg`, `image/gif` or `image/webp` | `inline` |
| Other UTF-8 text with a `.md` name | `text/markdown; charset=utf-8` | `inline` |
| Anything else, including HTML and SVG | `application/octet-stream` | `attachment` |

The disposition includes the encoded name, for example
`filename*=UTF-8''red%20bowl.png`. File responses also carry these headers.

```http
X-Content-Type-Options: nosniff
Content-Security-Policy: default-src 'none'; sandbox
Referrer-Policy: no-referrer
Cache-Control: private, no-cache
```

#### Store a file

Send the bytes as the body of `PUT …/files/{path}`. An empty file is fine.
For a note, send the complete UTF-8 Markdown including its header. A broken
header or a change to the note's ID is refused. You get back [the note](#a-note).

| Header | Meaning |
|---|---|
| `If-None-Match: *` | Create only. |
| `If-Match: "<version>"` | Replace only the version you read. |
| `If-Match: *` | Replace the current file regardless of its version. For a file other than a note this requires an existing path. |

Replacing different bytes without a header gives `428 version_required`.
A failed check gives `412 version_changed`. For a file, `detail.file` has
its current `path`, `version` and `size`, or is `null` if the file is gone.

Here is the answer for a new picture.

```json
{
  "kind": "file", "path": "knowledge/pics/bowl.png",
  "version": "aba1b18f84b154b864770a15fabcdf23d935202a", "size": 48213,
  "commit": "8fc251949677d7e3a58f6ef427cb6035bf92fb88",
  "previous_version": null, "previous_commit": null,
  "moved_from": null, "links_updated": [],
  "repeated": false, "already_applied": false
}
```

SRW checks the condition first, even for identical bytes. Repeating a
successful create with `If-None-Match: *` gives `412`. So does sending
the old version after a successful replacement. If you lose the answer,
check the current file. Sending the same bytes with the current version
or without a condition gives `already_applied: true` and `commit: null`.
Repeating `If-Match: *` can overwrite a later edit.

A path starts with `knowledge/`. It cannot reach `memory/` or any other
folder outside `knowledge/`. Leave out backslashes, control characters,
empty parts, `.` and `..`, also in encoded form. For `PUT` or the destination
of a move, use up to 400 characters in all and 1 to 120 per part.
No part may begin with a dot or
have leading or trailing spaces. You can read or delete existing dot files.
A bad path gives `422 invalid_path`. A folder at the file's path or a file
in the way of a folder gives `409 path_exists`.

Many computers cannot tell paths apart if they differ only in case or
in the Unicode spelling of the same characters. Creating, storing,
moving or restoring a note or file at such a new path also gives
`409 path_exists`. You can still rename `bowl.png` to `Bowl.png`.
If another file uses the name, move it away or delete it first. You can
do both in one batch. SRW leaves existing names from Git pushes alone.

`GET /api/knowledge/bases/{id}` reports the limits in bytes. The defaults are
`"limits": {"note_bytes": 1000000, "file_bytes": 26214400}`. A note holds
up to 1,000,000 bytes. A file holds up to 25 MB by default (1 MB = 1,048,576
bytes). An installation can set the file limit from 1 to 100 MB. An upload
or move above the file limit gets `413 file_too_large` with the limit in MB.
An oversized note gets `413 note_too_large`.

Each application shares a 256 MB memory budget across reads, writes and
moves. A file up to 1 MB is free. A larger read counts its size. A write
or move counts the bytes to send plus 384 KB for streaming. A batch
also counts the request body and text held during link repair, up to
the whole budget. If a plan needs more space than is free, SRW releases
the branch and plans again from the latest commit when space is available.
Requests wait in order of arrival for up to 15 seconds, then get
`503 storage_unavailable` with `Retry-After`.

#### Move, delete and undo

To move a file, send `PATCH …/files/{path}` with the new full path in `to`.

```json
{"to": "knowledge/menu/bowl.png", "update_links": true}
```

You may add `version` or use `If-Match`. You can also send `message` and
`idempotency_key` to [repeat a move safely](#repeat-a-write-safely).
Use a JSON boolean for `update_links`. Unknown fields are refused.
As for a [note move](#move-or-rename-a-note), leave `[`, `]`, `#`, `^` and
`|` out of the new path and avoid `.md.md` at the end. A move cannot turn a
file into a note or the reverse (`422 invalid_path`). A taken path gives
`409 path_exists`. A missing source gives `404`. Moving to the current path
gives `already_applied: true` with `commit` and `moved_from` both `null`.

After a move, the answer gives the old path in `moved_from` and the other
files edited in `links_updated`. The blob ID stays the same unless SRW
edits links in the moved file itself, for example in `index.md`.
By default SRW updates [links](#how-links-work) in the same commit,
including `![Bowl](bowl.png)`, `![[bowl.png|300]]` and
`[Report](report.pdf#page=3)`. Labels, widths and fragments stay. Set
`update_links` to `false` to leave links alone. Moving a note by path
works like moving it by ID and returns the note.

`DELETE …/files/{path}` accepts `If-Match`. For a file you get the same
fields as on a write, with `deleted: true`, `version: null` and `size: null`.
Links stay as written. They may stop working or find another file of the
same name. A second delete gives `404`. You can delete in an archived
project. Uploads and moves there give `409 archived`.

Keep the answer to undo a change. For a file, `previous_version` is its old
blob ID and `previous_commit` names a commit where you can still read it.
Both are `null` for a new file. A file's earlier versions stay in Git.
The versions and restore routes are for notes only.

- After deletion, read `GET …/files/{path}?commit=<previous_commit>` and
  `PUT` those bytes back with `If-None-Match: *`.
- After replacement, read the same way. Use `If-Match` with the version
  returned by the replacement so you keep any later edits safe.
- After a move, read the old bytes at `moved_from` with `previous_commit`.
  To move the file back, `PATCH` its current path with `to` set to that
  old path and `version` set to the version the move returned.
- To undo creation, `DELETE` with `If-Match` set to the returned version.

These steps require a valid write path and a file within the current
size limit. For a note, use [history and restore](#history-and-undo).

### Follow changes

Use the feed to keep a copy of the notes and other files up to date.

```bash
curl -G "$SRW/api/knowledge/bases/$KB/changes" -H "Authorization: Bearer $TOKEN" \
     -d since="$CURSOR" -d wait=30
```

| Parameter | Meaning |
|---|---|
| `since` | The `cursor` of an earlier answer. Leave it out for everything there is, or send `now` for a cursor without a list. |
| `wait` | Seconds to hold back an answer without changes, at most 30. It comes as soon as something changes. |
| `limit` | 500 entries by default, at most 1,000. |

```json
{
  "changes": [
    {
      "change": "changed",
      "kind": "note",
      "id": "summer-party",
      "path": "knowledge/family/summer-party.md",
      "title": "Summer party",
      "version": "aba1b18f84b1…",
      "moved_from": "knowledge/summer-party.md",
      "error": null,
      "pending": false
    }
  ],
  "cursor": "WyJkOTQx…",
  "more": false
}
```

Each note and each other file that changed is there once, as it is now, however
often it changed. The changes come from Git, so it does not matter who made
them: people, agents, applications, or a push to the repository. With `wait`, an
application normally sees a file written through SRW within about two
seconds. For outside pushes SRW checks Gitea every ten seconds and GitHub
every thirty seconds. Each new request also checks Git.

| `change` | Meaning |
|---|---|
| `changed` | The file is new, moved or has another `version`. `moved_from` gives the old path if SRW recognized a move. |
| `deleted` | The file is gone. |
| `unreadable` | The file is there but cannot be read as a note; `error` says why. Do not delete your copy. |

For a file, SRW recognizes a move when the old path is gone and the same
`version` appears at a new path. You get one `changed` entry with `moved_from`
and no `deleted` entry for the old path. For identical files, SRW takes old
paths in sorted order and uses each at most once.

To keep a copy, follow these steps.

1. Ask without `since` and take everything over.
2. Store the `cursor` together with your copy, and send it as `since` the next
   time, also after a restart. While `more` is true, ask again at once.
3. Remove `moved_from` from your copy on a move. If a path now has a
   different note ID, the old note is gone from that path.
4. On `410 cursor_unknown` the state the cursor names no longer exists, for
   example because the repository was replaced. Begin again without `since`, and
   drop what is not in that answer.

An entry can name a `version` you have already. You can reuse the bytes, but
check the path too. The file may have moved.

To show a filtered list instead, first ask for a cursor with `since=now`, then
load the list, and load it again when something changes. In this order nothing
is missed in between.

`pending` is true while the index does not have this state yet: reading the note
by its `id` may still bring the old text, and its file has the new one. The state
of the embedding and the number of links are not part of the feed. A connected
knowledge base answers `501`.

### History and undo

You can read the history of a project's note even after you delete it. SRW
follows the note's ID across moves. If another note takes over the same file,
its changes belong to that other ID. A connected knowledge base answers
`501 not_supported_here` for the requests in this section.

```bash
NOTE="$SRW/api/knowledge/bases/$KB/notes/summer-party"
curl "$NOTE/versions" -H "Authorization: Bearer $TOKEN"
```

```json
{
  "id": "summer-party",
  "versions": [
    {
      "commit": "8fc251949677d7e3a58f6ef427cb6035bf92fb88",
      "at": "2026-12-28T10:00:00+00:00",
      "change": "created",
      "path": "knowledge/summer-party.md",
      "moved_from": null,
      "version": "aba1b18f84b154b864770a15fabcdf23d935202a",
      "title": "Summer party",
      "error": null,
      "by": {"id": "b98bd11c-615f-414e-8e44-14819ced513a", "name": "Party team"},
      "via": "api",
      "job_id": null,
      "session_id": null,
      "restored_from": null,
      "message": "Start the guest list"
    }
  ],
  "cursor": null
}
```

You get the newest changes first, up to 20 per page by default (`limit` from
1 to 50). When a path belonged to another note, a page can have fewer entries
than requested or even an empty `versions` list. Keep sending the returned
`cursor` until it is `null`. Later changes stay out of these pages until you
start again.

| `change` | What happened |
|---|---|
| `created` | The note was added. |
| `changed` | Its file changed. |
| `moved` | `moved_from` gives the old path. The text may have changed too. |
| `restored` | `restored_from` gives the commit whose state came back. |
| `deleted` | `path` gives the last path. Both `version` and `title` are `null`. |

An [API move](#move-or-rename-a-note) keeps the ID. Without an `id:` line,
the file name gives the note its ID. If you push a
rename that changes that ID, the new history starts with `moved` and
`moved_from` gives the old path. Look up the deleted ID for earlier changes.
A copy made by restoring to a new `id` starts its own history with `restored`.

`at` is the commit time in UTC. If SRW could not read the file as a note,
`error` says why, `title` is `null` and you still get the file's `version`.

`via` tells you how the change was made (`cockpit`, `api`, `mcp`, `agent` or
`system`). `by` gives the account ID and its display name if the account still
exists. For a direct push, `via` is `git` and `by` gives the author's name
with a null ID. Older commits can have `null` for `by` or `via`. These names
come from the commits, and anyone who can push to the repository can write
anything there.

#### Read an earlier version

Use the full `commit` ID (40 to 64 hexadecimal digits). You can pick any
commit in the repository, even one that changed only other notes.

```bash
COMMIT=8fc251949677d7e3a58f6ef427cb6035bf92fb88
curl "$NOTE?commit=$COMMIT" -H "Authorization: Bearer $TOKEN"
curl "$SRW/api/knowledge/bases/$KB/files/knowledge/summer-party.md?commit=$COMMIT" \
     -H "Authorization: Bearer $TOKEN"
```

The first request gives you [the note](#a-note) as it was at that commit,
including its path. `modified_at` is the last change up to then. `access`
gives your rights today. `index` and `links` are `null`. Sending `include`
with `commit` gives you `422 invalid_parameter`.

The second request gives you the [exact bytes](#list-and-read) at that path
and the `version` as the `ETag`, even for binary data or a broken header.
For an unknown commit or a missing item, the note route gives
`404 version_not_found` and the file route gives `404 not_found`.

#### Restore a note

A restore keeps later changes in the history. You get the same answer as for
[other writes](#write-notes), and you can send `message` and `idempotency_key`
here too.

**The note still exists.** Pick the `commit` to bring back. Set `VERSION` to
the `version` you read on the **current** note (`GET …/notes/{note}` without
`commit`). The file stays at its current path. You cannot send `path` here.

```bash
curl "$NOTE/restore" -H "Authorization: Bearer $TOKEN" \
     -H "Content-Type: application/json" \
     -d "{\"commit\":\"$COMMIT\",\"version\":\"$VERSION\"}"
```

You can also use `If-Match` for the version. Without either you get
`428 version_required`. If the note changed you get `412 version_changed`
with the current note. `"version": "*"` replaces whatever is there. A restore
makes a new commit unless the text is already the same. In that case you get
`"already_applied": true` and `"commit": null`.

**You deleted the note.** Send `{}` to get its last state before deletion,
or give a `commit` to choose another. It gets its old ID and path back.
If another file uses the path, you get `409 path_exists`. Send a different
`path`, for example `knowledge/plans/summer-party.md`.

```bash
curl "$NOTE/restore" -H "Authorization: Bearer $TOKEN" \
     -H "Content-Type: application/json" -d '{}'
```

**You want a copy.** Give the copy a new `id` and leave out `version`. It
goes beside the original as `<id>.md` unless you give a `path`. The original
stays as it is, even if you deleted it. Only a deleted note lets you leave
out `commit`.

```bash
curl "$NOTE/restore" -H "Authorization: Bearer $TOKEN" \
     -H "Content-Type: application/json" \
     -d "{\"commit\":\"$COMMIT\",\"id\":\"party-copy\"}"
```

In all three cases the file comes back byte for byte, except when SRW needs
to set the header's `id` to keep the right ID. The usual write permissions
apply, including the owner's rights over the charter and the tags `ready`
and `parallel-safe`.

#### Find deleted notes

```bash
curl "$SRW/api/knowledge/bases/$KB/deleted" -H "Authorization: Bearer $TOKEN"
```

`notes` lists each deleted ID once, newest first, with its last `title`,
`type`, `status`, `tags`, `path` and `version`. `deleted_at` is when SRW saw
the deletion. You get 50 notes per page (`limit` from 1 to 200). Use `cursor`
as above. The list leaves out notes deleted before this version of SRW and
notes created and deleted by pushes between two checks of the repository.
If the file was `knowledge/<id>.md`, you can still look up its history by ID.

Deleting a note leaves its old text in the repository. Project members can
still read it there. Deleting the whole project also deletes its managed
repository.

### A token for one knowledge base

Give an application its own token, and let it open only what it needs: tick
`knowledge:read` or `knowledge:write` in **Settings → API Keys** and choose
**Only the ones I choose**. The token then carries `knowledge:read:<id>` or
`knowledge:write:<id>`, which includes reading. It opens these knowledge bases
and the few routes that work with any token, and nothing else, also when it
belongs to an administrator. You must be a member of the project, and the token
loses the knowledge base when you leave it.

An application for several people keeps one such token on its server. Never put
a token into a web page.

### What an error looks like

Knowledge base errors have a code and a message, for example
`{"detail": {"code": "not_found", "message": "…"}}`. If a parameter or
request field has the wrong type or falls outside its allowed range, you get
`422` with a list of validation errors in `detail`, as on other routes.

| Status | Codes |
|---|---|
| `403` | `read_only`, `owner_only` |
| `404` | `not_found`, `version_not_found` |
| `409` | `id_exists`, `path_exists`, `archived` (the project), `no_repository`, `idempotency_key_reused` |
| `410` | `cursor_unknown` |
| `412`, `428` | `version_changed`, `version_required` |
| `413` | `note_too_large`, `file_too_large`, `commit_too_large` |
| `422` | `invalid_parameter`, `invalid_cursor`, `invalid_pattern`, `search_too_slow`, `edit_no_match`, `edit_not_unique`, `section_not_found`, `section_not_unique`, `invalid_header`, `invalid_text`, `invalid_path`, `invalid_id`, `id_fixed`, `reserved_field`, `too_many_files`, `operations_refused` |
| `501`, `503` | `not_supported_here`, `storage_unavailable` |

A token without the scope, or limited to other knowledge bases, gets plain
text in `detail`.

## Message reply

`POST /api/jobs/{job_id}/messages/{thread_id}/reply` accepts
`{"message": "recycled", "urgent": false}`. The job owner, a project editor
or owner, or an administrator can reply. A running job keeps its existing
reply delivery: a matching blocking question resumes it, an urgent reply
uses guidance, and other replies wait for its next break. Queued replies and
guidance not acknowledged before an officer job ends carry into a new job.
An acknowledgement means the agent durably received the answer; it does not
prove the agent completed the requested action.

The response includes `delivery_strategy`, `sequence`, and optional plain
`delivery_message` text. Officer reply strategies are:

| Strategy | Meaning |
|---|---|
| `starts_officer_run` | The answer is saved for a new worker job when it is free and within its daily limit. |
| `officer_on_hold` | The answer is saved until the officer is released. |
| `reply_already_recorded` | This answer to this outbound message was already saved. |
| `recorded_unverified_sender` | An email sender does not match the owner's address; the message is recorded and starts no job. |

Submitting identical text from the same person for the same outbound message
is idempotent, including after the follow-up job ends. A new outbound message
permits that answer again. Another email with the same text is another answer;
the same Message-ID counts once. The email
claim, message log and pending reference commit together; the follow-up job
and removal of its references commit together. The kickoff names the source of
each answer: a signed-in person, or the user by email. A matching From address
does not prove the sender, so for an answer by email the worker is told to ask
for a confirmation in the app before anything that costs money or cannot be
undone. Other jobs and standing officer thread routes retain their existing reply behavior.

## Your legion

`GET /api/me/legion` returns in one read what the Cockpit's legion and
`srw legion` draw, grouped by project: the top-level jobs that have not
finished, the automations, the project officers, and the sessions that are
in a turn or wait for you, or whose last turn ended within 24 hours, unless
you ended the session. Sub-jobs are left out, and so are jobs whose `origin`
is `bench` or `lifecycle`. A job that an automation started is no unit of
its own: it is the automation's. The token needs `jobs:read`. Sessions are
included only when it also has `chat:read`.

It holds the jobs and automations that you own or that belong to a project
you are a member of, in any role, your own sessions, and the officers of your
projects. For an administrator it holds everyone's jobs, automations and
officers, as **All data** does in the Cockpit; a token counts as an
administrator's only with the `admin` scope. Send `X-Admin-View-As: user` to
get what **Only my data** shows. Sessions are always your own.

| Query parameter | Meaning |
|---|---|
| `dots` | 1 to 200, default 13: the most units listed per project. The rest are counted in the project's `more`. |
| `frames` | The most projects in the answer. With more than that, it holds the first `frames` − 1 (at least one), so that a client can draw a last frame for the rest. Leave it out for every project. |
| `project` | A project's ID, or `none` for work without a project: only that project. A project you cannot see, or one with nothing in it, gives an empty `centuries`. |

The answer:

- `centuries` has one entry per project: `project_id` and `project_name`
  (both `null` for work without a project), `owner_name` for another user's
  personal project, `officer` for a legacy session (or `null`), optional
  `officers` for named pairs, `units`, and `more` (`count` and
  `by_state` of the units not listed). Projects with work that is running or
  waiting for you come first, then the most recently active.
- Each unit has `kind` (`job`, `automation` or `session`), `id`, `title`,
  `state`, `detail`, `model`, `since` and `workspace` (`asleep`, `waking`,
  `releasing`, `held`, `volume_missing`, `volume_replaced` or `null`); an
  automation's is that of its running job, or `null` when none runs. The two
  volume words mean what they mean as a `reason_code` of
  `container_lifecycle`. An automation adds `next_run_at`,
  `last_status` and `job_id`, its running job. An officer has
  `thread_id`, `state`, `detail`, `model`, `since`, `next_wake_at` and
  `can_open_session`. Named officers also have `name` and `worker_id`.
  They have no session to open. Their two automations appear together as
  one officer, excluded from the unit count. A worker with unfinished work
  shows `awake`. A resting officer shows `asleep` and its next scheduled
  check if available. Disabling both automations shows `held`.
- `state` is one of `working`, `waiting` (for you: a review, a reply, an
  approval), `standing_by` (queued, scheduled, resting between turns) and
  `paused`. `detail` is a code that says more, such as `processing`,
  `pending_review`, `queued`, `scheduled` or `approval`.
- `models` describes the model of each unit and officer in the answer, by
  model ID: `label`, `maker`, `in_catalog`, and `color` with `custom` (an
  administrator's `#rrggbb`, or `null`) and `default` (a colour key, see
  [Model colours](models.md#model-colours)). A unit whose `model` is `null`
  has no entry.
- `totals` counts the units by state over every project, listed or not, and
  the officers; `projects_total` counts the projects; `view` is `all` or
  `mine`.

New `detail` codes and colour keys may be added. Show the `state` for a code
you do not know. An installation older than the legion answers `404`.

## Examples

### n8n: start a job for each new email

1. Add an **Email Trigger (IMAP)** node for the mailbox.
2. Add an **HTTP Request** node:
   - Method: `POST`
   - URL: `https://api.example.com/api/jobs`
   - Authentication: **Generic Credential Type → Header Auth**, with name
     `Authorization` and value `Bearer ak_<your-token>`
   - Send Body: on, Body Content Type: **JSON**, Specify Body: **Using
     JSON**, with this expression (`JSON.stringify` keeps quotes and line
     breaks in the email from breaking the JSON):

     ```text
     {
       "description": {{ JSON.stringify("Draft a reply to this email.\n\nSubject: " + $json.subject + "\n\n" + $json.text) }},
       "expert": "scholar",
       "config_override": {"autonomy": "review"}
     }
     ```

The token needs the `jobs:write` scope. Each email creates a job that waits
for your review in the Cockpit.

### Python

```python
import os
import time

import httpx

API = "https://api.example.com/api"
HEADERS = {"Authorization": f"Bearer {os.environ['SRW_TOKEN']}"}
END_STATES = {"completed", "failed", "cancelled", "pending_review"}

job = httpx.post(
    f"{API}/jobs",
    headers=HEADERS,
    json={"description": "List the open issues labelled 'bug'.", "expert": "scholar"},
    timeout=30,
).raise_for_status().json()

while True:
    status = httpx.get(f"{API}/jobs/{job['id']}", headers=HEADERS, timeout=30).json()["status"]
    if status in END_STATES:
        break
    time.sleep(30)

print(job["id"], status)
```

This token needs `jobs:read` and `jobs:write`.

## Errors

| Status | Usual cause |
|---|---|
| `401` | The token is missing, malformed, revoked or expired. |
| `403` | The token lacks the scope, or your user cannot access the job, project or automation. |
| `403` with `CSRF check failed` | The call changes something and carried your Cockpit login instead of a token. Send the `Authorization` header; in the interactive reference, choose **Authorize** first. |
| `404` | The resource does not exist or is not visible to you. |
| `409` | The request conflicts with the current state, for example run-now on an automation whose project is archived. |
| `422` | The body does not match the schema. The response names the field, not the value you sent. |

If an endpoint behaves differently from this page or the reference, please
[open an issue](https://github.com/superhuman-remote-worker/srw/issues).


## Job files

`GET /api/jobs/{id}/repo/contents?path=output` lists a job's files.
`GET /api/jobs/{id}/repo/file?path=output/report.md` reads one file as
`{path, content, encoding, size}`. `encoding` is `utf-8` for text or
`base64` for binary data. Text sizes keep the existing character count;
binary sizes count bytes. Listings keep `{name, path, type, size}` entries.
The existing job access and project scope rules apply to both routes.

The job's workspace selects the source; the job's `file_source` names it
(`storage` or `git`). A virtual job reads current files
from object storage. A job with Git reads its last pushed commit. A job that
upgraded from virtual to a container keeps the Git view, including the files
copied into the container. Git jobs accept `ref` as before; virtual jobs
reject it with HTTP 400 because their files have no Git revisions.

Add `download=true` to the file route for an attachment. It sends
`application/octet-stream`, `nosniff`, a sandbox CSP and `private, no-store`.
The Cockpit uses this for deliverables and relative summary links such as
`[report](output/report.md)`. The files view, MCP `list_job_files` /
`get_job_file`, and `srw files` / `srw cp` use these same routes.

Virtual paths must use relative POSIX syntax, without parent segments,
backslashes, control characters or repeated separators. Framework scratch,
transport files, files excluded by the standard job commit rules and the usual
names of credentials (such as `.env.production`, `*.pem` or `.aws/`) stay
hidden. A file with a secret under another name is visible to every member
who can read the job. Reads are capped at 50 MiB, including when a file grows during the
read. Missing files return 404, oversized files 413, and unavailable or busy
storage 503. An empty listing means no visible files; it does not mean storage failed.

Virtual files are individual objects at
`<VIRTUAL_WORKSPACE_RCLONE_ROOT>/jobs/<job-uuid>/<relative-path>`.
The root comes from `virtualWorkspace.rclone.root`, or the bundled
`garage.buckets.workspaces` bucket (`srw-workspaces` by default).
Credentials come from deployment configuration, never the job or the request.
Files remain after job completion, failure or cancellation, with no age-based
expiry from SRW. External bucket lifecycle rules still apply. They are still
available a day or a month later while the job and its durable store remain. This follows the Git file lifetime; snapshot
retention does not shorten it. Snapshots normally use a separate bucket,
`srw-snapshots`. Keep those storage roots separate.

Deleting the job removes API access to its files. The existing job deletion
path does not purge the virtual prefix, so orphaned objects may remain in the
store. This read surface does not change that cleanup behavior. The development
`memory` store has no durable files for the orchestrator to read: these routes
report it as unavailable.
