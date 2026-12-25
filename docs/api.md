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
takes an [`idempotency_key`](#repeat-a-creation-safely). `GET /api/users/me/capabilities` returns what its owner may use
(the resolved grants). These routes work with any token.

**Rotate** creates a replacement token with the same name, scopes and expiry.
The old token keeps working for 24 hours so you can switch your tool over.
A token with the `admin` scope can be rotated only while you are an admin.
**Revoke** stops a token immediately.

### Scopes

| Scope | Allows |
|---|---|
| `jobs:read` | Listing and reading jobs and automations, including a job's run record and a project's run record export; reading your [legion](#your-legion); reading projects, experts, skills, connectors, models and manifests; reading your own preferences, with your default models; validating, previewing and exporting manifests. |
| `jobs:write` | Creating, renaming, pausing, resuming, cancelling, approving and deleting jobs; creating and changing automations. |
| `chat:read` | Reading sessions, their message history and their run records; with `jobs:read`, your sessions in the legion and the archived model requests of your sessions. |
| `chat:write` | Starting sessions and sending messages. |
| `knowledge:read` | Searching knowledge, reading sources and citations. |
| `knowledge:write` | Creating, changing and deleting knowledge notes and citations. |
| `resources:write` | Applying manifests and deleting stored resources: the configuration of your own account and of projects you can edit. This changes what later jobs run. A manifest that contains a Job also needs `jobs:write`; one that contains a Project also needs `projects:write`. |
| `projects:write` | Creating, changing and deleting projects through manifests, including what a project's officer may spend. Used together with `resources:write`. |
| `admin` | Everything above, plus the direct routes that create, change and delete projects, experts, skills, connectors and models, changes to the shared catalog, and administration. Only an admin can create a token with it. |

`write` does not include `read`: a tool that creates jobs and then checks on
them needs `jobs:read` and `jobs:write`. A request whose token lacks the
scope gets `403` with `Insufficient token scope: requires …` naming the
missing scope.

A token without `admin` can use projects, experts, skills and connectors in
the jobs it creates. It can change them through manifests only. With
`resources:write`, `POST /api/manifests/apply` and
`DELETE /api/resources/{id}` change what you could change in the Cockpit: your
own account, and projects where you are an editor or the owner. The shared
catalog stays with admins. Creating, changing or deleting a project, expert,
skill, connector or model through its own route (for example
`PATCH /api/projects/{id}`) still needs `admin`.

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
| `expert` | The expert that runs the job: a bundled expert name such as `scholar` or `developer`, or the ID of an expert from the Cockpit. `GET /api/experts` lists what you can use. Leave it out to use the installation's default worker expert. An expert that names a skill you cannot see (another user's private skill) is refused with `422`, naming the skill. |
| `project_id` | Run the job in a project. You need at least the editor role on it. |
| `priority` | 0 to 10, default 5. |
| `phases` | `true` or `false`: whether the job plans in phases. Without phases the job does its task directly and ends with `job_complete`; with phases it plans, works through todos in phases and reviews its result, for long work. Leave it out to use what the project default or the expert says, which is `false` unless one of them sets `phases`. A job that starts inside a live session (`live_session`) always plans in phases, so `false` is refused there. `GET /api/jobs` and `GET /api/jobs/{id}` return `phases` for each job (`null` for a job from before this setting and for one on a custom harness). |
| `network_tier` | The network of the job's workspace: `no-internet`, `internet-only` or `home-allowed` (see [Network](#network)). Leave it out to use the project's default, then the installation's. |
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

### Follow and control a job

| Request | Does |
|---|---|
| `GET /api/jobs` | Lists the jobs you can see. Filter with `status`, `origin` or `project_id` (each can repeat); `search` matches the task text, the name and the start of the ID. Each job has `held_by` and `held_by_job_id`, as in its progress below, and `freeze_type`, the kind of stop it is at (for example `project_archived`) or `null`. |
| `GET /api/jobs/{id}` | Returns one job, including its `status`, its network (`network_tier`) and where that came from (`network_tier_source`, see [Network](#network)). `model` and `model_source` name the model it runs on, `expert_display_name` its expert, and `admission_model_notices` the default models its creation skipped. `review_skipped` is `true` for a completed job that was set to be reviewed by a critic and never was, for example because it was approved by hand before a critic started. `pending_approval_request_id` is the open request for a root command or a VM that the job waits for, or `null`. The complete configuration the job was admitted with, `resolved_config`, can be several hundred kilobytes and is left out; add `?include=resolved_config` to get it (without credentials). |
| `GET /api/jobs/{id}/run-record` | Downloads the job's run record: its configuration, each start's software and connectors, and what the model received, as one JSON document with a digest. See [Reproducing a job](reproducing-a-job.md). |
| `GET /api/jobs/{id}/progress` | Returns the job's progress and `status`. `held_by` says what holds a `paused` job, and is `null` for any other. `completion_report_parked`: the server could not process the job's last report, and a resume is refused until an administrator releases it. `worker_execution_outcome_unknown`: a command was interrupted and nobody knows whether it finished, so a resume is refused. Any other value, such as `public_pause`, waits for a resume. `held_by_job_id` is the parent job (or one further up) that is paused, failed or cancelled; this job goes on when that one does. It is only given for a `created` or `paused` job, and only when `held_by` is `null`. A `paused` job with neither is picked up again by itself, unless it is frozen (`freeze_data` in `GET /api/jobs/{id}`, `freeze_type` in the list): then it can wait for a resume or a decision. `tasks` is the list of steps the agent keeps for itself (`id`, `description`, `status`, `priority`, `notes`, `created_at`, `completed_at`), current while the job runs and empty for a job that keeps none. |
| `GET /api/jobs/{id}/result` | Returns what the job handed in and what the server found (see [Read the result](#read-the-result)). `404` until the agent has reported a result. |
| `GET /api/jobs/{id}/result/items/{item_id}/content` | Downloads one deliverable or evidence file by its `id` in that answer. |
| `PATCH /api/jobs/{id}` | Renames the job. Body: `{"title": "…"}`, at most 200 characters; `{"title": null}` removes the name. The task text (`description`) does not change. |
| `PUT /api/jobs/{id}/pause` | Pauses the job. It stays paused until you resume it. |
| `POST /api/jobs/{id}/resume` | Resumes a paused or failed job. Optional body: `{"feedback": "…"}`. A job that stopped for a review needs the feedback, in `pending_review` and also when it was cancelled at the review of a phase: without it the answer is `422` with the code `feedback_required` and nothing changes. To accept the work as it is, approve the job. A job that has not started yet (`created`) while its workspace is still starting is left as it is (`200`, the message says it has not started), and with `feedback` the answer is `409` `job_not_started`. If that workspace ran out of time starting, the call replaces it and the job starts on the same storage. If the job's VM could not be created, the server first checks that nothing of it is left. Shortly after the failure the answer can therefore be `409` with `vm_stop_unproven`: send the resume again after about three minutes. `409` with `vm_stop_needs_help` means that waiting does not help: an operator has to copy files out of the VM's disk and delete the VM first. While the job's VM is being replaced, or that VM or its disk is still being cleaned up or deleted, the answer is `409` and the job stays as it is; the message says why. The code `job_disk_delete_left_open` means that an earlier `DELETE /api/vms/{id}`, with the job's `id`, was not finished: send that again, then the resume. If the VM does not answer, this version of the server cannot finish it. `job_old_vm_left` means that an operator has to delete the job's old VM first. `job_old_vm_counted` means that CPU and memory are still reserved for that VM, and that an operator has to look at it. `job_vm_not_ready`: the job waits for a VM that is not ready. If the VM is still starting, the job goes on without a resume; if this lasts, cancel the job; once its VM is gone, a resume works. `job_vm_still_there`: the job has ended and its old VM is still there. Send the resume again after a few minutes; if this lasts, an operator has to delete the VM. Copy out the files that are still needed before that, because the disk can go with the VM. |
| `POST /api/jobs/{id}/approve` | Approves a job in `pending_review`. A job that stopped after a phase goes on with the next one; any other job is completed. Optional body: `{"notes": "…"}`. |
| `PUT /api/jobs/{id}/cancel` | Cancels the job. `409` with `job_editor_open` means that the editor (IDE) of a job on a VM is open: close it, then cancel the job again. If the VM is asleep, its disk is kept until you delete the job. `"cleanup_pending": true` in the answer means the job is cancelled and its workspace is still being released in the background; there is no need to cancel again. |
| `DELETE /api/jobs/{id}` | Deletes the job. Only its creator, the project owner or an admin can delete it. A job that still keeps its workspace container, such as one in `pending_review`, answers `409` with the code `job_workspace_kept` and deletes nothing: cancel it first. A job on a VM is deleted directly, together with its disk, also in `pending_review`. The server first checks whether such a delete can finish, and a refused one leaves the job as it was. `409` with `job_running` (an agent still works on the job) or `job_not_cancelled` (its VM still runs) means: cancel it first. `503` with `job_editor_open` means that the editor (IDE) of the job is open: close it, then delete the job again. An editor tab that has no connection any more holds neither a cancel nor a delete. `503` with `job_approval_pending` means that the approval of the job is still being written into its repository and its project: send the delete again in a minute. A delete waits for that at most ten minutes after the approval. `503` with `vm_in_use` means that its VM is just being made, that an agent still works in it, that the end of the job is still being processed, or that the server is still stopping, waking or repairing the VM: send the delete again in a minute. A job that waits while its VM falls asleep or wakes is cancelled by the first delete. A job in the shared pool that still waits for its first VM is cancelled by the first delete, which answers `503` with `job_cancelled_vm_not_given_up`: send the delete again in a minute. For about a minute after the cancel, while its workspace is released, a delete answers `503` with `job_workspace_releasing`; send it again then. `503` with `job_git_unreachable` means that the Git server did not answer, or answered with an error of its own, so the job's repository could not be deleted. Nothing of the job was deleted: send the delete again in a moment. `409` with `job_git_needs_admin` means that the repository cannot be deleted until an administrator does something. Nothing of the job was deleted, and the log of the orchestrator names the reason. If Git refuses the login (`401` or `403`), correct `GITEA_ADMIN_USER` and `GITEA_ADMIN_PASSWORD`. If Git was taken out of the installation, set it up again with the same `GITEA_ADMIN_USER`; it may be empty, and it can be taken out again after the delete. If the repository belongs to another Git user, set `GITEA_ADMIN_USER` back to that one for the delete. If somebody changed the description or the name of the repository, or moved it to another owner (the log says `301` or `307` for these two), delete the repository in Git by hand. Then send the delete again. `503` with `job_volume_changed` means that the volume claim of the job was changed by hand: the message names it, and an administrator has to correct or delete that claim. When the job's VM does not answer, the server stops it from outside and deletes its disk. The job stays until the stop is proven, which takes at least six minutes. Until then a delete answers `503` with `vm_stop_unproven`, and the message says how many minutes are left, or that the VM's node could not be checked. The server goes on by itself when the job has ended; a delete after that removes the job. A job that only waits (`paused`, for example) goes one step further with each delete, and is cancelled once its VM is gone. If its disk was kept, it is cancelled only together with the delete of the disk. A job whose disk is being deleted cannot be resumed (`409` with `job_disk_being_deleted`): send the delete again. `409` with `job_disk_delete_needs_update` means that this version of the server cannot delete a disk that was kept when a VM of the job was stopped, also when the job runs on another VM since. `409` with `job_vm_delete_needs_update` means that it cannot finish the delete of the job's VM. The VM was recorded without a resource charge; or the job runs in the shared pool and `orchestrator.vmJobCancelRetention` is off; or its disk was deleted before; or the job ended before its first VM was made. (A cancelled job of the shared pool that only waited for free capacity, `vm.resourceAdmission`, can be deleted. A child job cannot, nor one with a prepared disk or with a repository that could not be created.) Delete the job again after an update of the server. `409` with `job_vm_not_made` means the same for a job that has not ended, and there is a way out: wait until the job has its VM, then cancel the job and delete it. `409` with `job_vm_creation_stopped` means that the creation of its VM stopped with an error: resume the job, and when its VM is there, cancel the job and delete it. The codes `job_vm_not_made_let_it_end` and `job_vm_creation_stopped_let_it_end` mean the same for a job of the shared pool that the server could not delete after a cancel: let the job run to its end instead, then delete it. That is so as long as `orchestrator.vmJobCancelRetention.enabled` is off, and never for a child job. An administrator can turn it on. `409` with `job_vm_delete_left_open` means that an earlier `DELETE /api/vms/{id}`, with the job's `id`, was not finished: send that again, then delete the job. If the VM does not answer, this version of the server cannot finish it: delete the job after an update of the server. `409` with `vm_recovery_paused` means that the recovery of the job's VM is paused and does not go on by itself: retry the recovery or, if the job has not ended, cancel the job, then delete it. A job whose VM could not be created can answer `503` with `vm_stop_unproven` too, shortly after the failure: send the delete again after about three minutes. `409` with `vm_stop_needs_help` means that waiting does not help: an operator has to start the VM once, or has to bring back the node it ran on or remove that node from the cluster, or has to copy files out of its disk and delete the VM. The message says which, and names the command. `409` with `vm_disk_unknown` means that a disk has the name of the job's disk, but the server has no record of it. The job is unchanged; the message names that disk, and an administrator has to look at it and delete it first. `503` with `vm_check_failed` means that the server could not check whether the VM and its disk are gone: send the delete again in a few minutes. |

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
| `POST /api/automations/{id}/run-now` | Starts a job now. The schedule is not changed. An optional body `{"prompt": "..."}` replaces the stored prompt for this one job. The run counts toward `max_fires_per_day`; once that limit is reached the answer is `409` and nothing is started. |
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
| `job_shape` | The connectors and the workspace of each job, for every trigger type: `{"execution": {"connectors": {"<alias>": {"ref": {"name": "…"}}}}, "workspace": …}`, written as on a [job request](#create-a-job). The connectors you name are the job's whole selection; without `execution` each job gets your default connectors. Leave `workspace` out for the project's default, or send `null` for no workspace. A connector you cannot use is refused with `422` when you save, and a run whose connectors you have lost since is not started (`last_status` says why). |
| `project_id` | Runs the jobs in a project. You need at least the editor role on it. |
| `network_tier` | The network of each job the automation starts (see [Network](#network)). Leave it out for the project's default at each run. It is checked when you save the automation and again each time it starts a job; a `PATCH` with `null` removes it. |
| `enabled` | `false` creates the automation paused. |
| `max_fires_per_day` | Upper limit on jobs per day. Default 100. |

An automation with an expert from the Cockpit checks each time it fires that
you can still use that expert. If you cannot, the run fails instead of
falling back to another expert. To switch a `PATCH` back to a bundled expert,
send `"expert_id": null` with the new `expert`.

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
| `GET /{name}/memory` | Read the shared note, its source path, availability, limits and current blob. Requires project membership and `memory:read`. |
| `POST /{name}/memory/edits` | Add, replace or remove lines. Requires project ownership or administrator access and `memory:write` for a token. |
| `DELETE /{name}` | Remove the pair and keep job history. Deleting a single half returns `409`. |

Setup, changes, hold, release and removal require project ownership or an
administrator. A personal access token needs `admin` for those actions.
Setup also requires the `unattended_operations` capability. A body of
`{}` schedules a check every 15 minutes using `centurion-wake` without a
workspace. Its worker uses `general-worker` on demand with a virtual
workspace and a daily limit of 48 starts. For a held officer with a custom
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

Editors can supply a one-off prompt to the worker. A worker can record
what it handled. The wake check can only read that record. During Talk,
members can read the shared note and owners can change it. The model
receives a labelled tool result with the source path and writer. Saved
text can come from mail and must be treated as untrusted data.

The officer uses the project's managed knowledge repository. Setup can
provision one for a new project, including a Project created by a manifest.
Both automations wait until it is ready. If the project already uses an
incompatible repository or has older notes awaiting adoption, resolve that
conflict before setting up the officer.

The file at `memory/officers/{worker_automation_id}/MEMORY.md` survives
edits and holds. Removing the officer removes its current file after the
database change commits. If the forge is unavailable, the service retries.
Git history remains. A replacement with the same name starts with an empty
file at a new path. Check `available` before treating an empty result as an empty file.
For an edit, send the `blob` from the last read as `base_blob` (use
`null` for a new file). A concurrent change returns `409` with code
`stale`. Refresh the note before retrying.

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
