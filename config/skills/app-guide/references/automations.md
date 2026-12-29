---
guide_id: automations.schedule
content_type: how_to
capability_ids:
  - automations.manage
journey_ids:
  - automations.create
---

# Schedule jobs or run them on demand

An **automation** saves a job template. A schedule creates a job at each due
time. **On demand** saves the template without a schedule. Use **Run now**
or the run-now API to start it. For work that runs once at a set time, plan a
job instead: **Start later** in **New Job**. A live automation answers incoming live
sessions on its selected connector: **Voice** chooses who speaks (made under
**Customize → Voice pipelines**; not chosen, it is the expert's own voice or the
line's), and **What the voice should know** gives it its facts. To enable it, or to save it enabled, that
connector must be available in the automation's project. For a mailbox, use a
scheduled check or let an external service request a run.

**Workspace** decides how soon a live automation can help. The voice speaks at
once, but the agent behind it can answer questions only after the workspace has
started: 40 to 60 seconds in our tests, about 10 with **No workspace**. A
question asked earlier waits, and the agent answers it when it is there. A new
live automation preselects what its expert recommends, unless the project has a
workspace default of its own, and the form says so when the chosen workspace has
to start first. One saved earlier keeps its workspace: open **Edit** and choose
**No workspace** if its agent needs no files and no shell.

## Connectors and access

For scheduled work that reads a mailbox or database, select the connectors
in the editor. **Use default connectors** uses the owner's defaults. Turn
it off to select the complete set for the job. An empty selection then
attaches none. SRW checks the owner's access at save time and again when
the job starts. Do not invent a connector attachment through project linkage,
prompt wording, or a review setting. Check the connector's available tools,
access level and recipient restrictions before promising a delivery.

Related features are not proof of a supported combined workflow. For example,
the guide documents no built-in invoice generator or finance delivery
template. You can schedule a Friday job, select an Email connector and test
a draft. Confirm the source of the usage data, PDF creation, attachment
support and approval to send before enabling unattended delivery.

## Create and test one

1. Open **Automations** and choose **New automation**. To keep it inside a
   project, use **Manage automations** on that project's page; the resulting
   Automations view is scoped to the project.
2. Enter a name and optional description.
3. Choose **On demand** or pick a schedule preset. A custom schedule takes a
   five-field cron expression.
4. For a schedule, choose an IANA timezone and check the preview.
5. Choose the expert, model, connectors and workspace. Write a self-contained
   prompt that states what a successful run should produce.
6. Start with **Review** autonomy unless unattended completion is genuinely
   safe. Under **Advanced options**, you can also set priority, the maximum
   fires per day and the catchup window.
7. Choose **Create automation**, then use **Run now** once and inspect the
   spawned job under **Jobs** before trusting the schedule.

**Run now** counts toward the daily limit. It does not move the next scheduled run.
The run-now API accepts a one-off prompt. At the limit it returns 409. A held
project officer refuses manual starts on both automations. An officer does one
run at a time: runs asked for while it is busy wait in line, each with its own
prompt, and stand under **Upcoming** in **Jobs**, where they can be cancelled.
The same line holds the runs an officer plans for itself with `schedule_job` and
`as_me`, for something that has to happen at a clock time.

An answer to an officer's message can start another worker job after its
previous job ends. Answers queued during a job carry over if it ends before
reading them. A hold or daily limit keeps them waiting. Several answers can
share a job; the Officers tab shows a waiting run. An outside run request
keeps its own prompt and runs separately; what has waited longest goes first. An
answer by email counts too, when
it comes from the owner's address to the message's reply address. A sender
address can be forged, so the officer asks for a confirmation in the app
before anything that costs money or cannot be undone.

## What the schedule creates

Each fire creates a normal job with the automation's current prompt, expert,
autonomy, priority, and optional project. Whether the job plans in phases
follows its expert: most experts do the task directly, without a plan or
phases, which suits one step with an obvious end. An expert meant for long,
open-ended work has **Plans in phases** on. The project supplies its context and knowledge.
Check which connectors the job actually received before using it as a template.

Each fired job gets the project's default network, or the installation's
(see **Choosing a network** in the jobs guide), unless the automation names
one: **Network** in the editor, or `network_tier` through the API
(`no-internet`, `internet-only` or `home-allowed`). SRW checks it when the
automation is saved and again at each fire, as the automation's owner, so a fire
is refused when the project has since been narrowed below it.

An expert selected from the database-backed roster is pinned by its
stable ID, so renaming it does not silently repoint the schedule; later edits
to that same expert do affect future fires, and SRW blocks deleting it while
the automation still references it. Bundled experts remain name-based. An API
automation stored as unpinned `worker_base` resolves the owner's effective
worker default at each fire.

Use **Run now** after changing the prompt, expert configuration, project
override, or autonomy and inspect the resulting job before relying on the next
scheduled fire.

## Pause, resume, edit, and delete

- The row switch pauses or resumes future scheduled fires. Resuming calculates
  the next run from the current time; it does not replay everything missed
  while paused.
- **Edit** changes the template used by later fires.
- **Run now** is a manual test or one-off fire; the normal schedule remains
  unchanged.
- **Delete** removes the schedule, not jobs it already created. Past jobs and
  their outputs remain available.
- The Automations list shows the next run, last fire, and last status. Use
  **Jobs** and the **Inbox** to inspect and review the actual runs.

For shared project automations, viewer membership grants visibility and editor
membership grants management; the owner and administrators retain their normal
access.

## Safety and missed runs

- **Max fires per day** limits scheduled and manual starts together. Reaching it
  automatically pauses the automation so a bad schedule cannot continue
  launching jobs.
- The **catchup window** controls an overdue scheduled fire after an
  orchestrator outage. A fire still within the window may run; an older one is
  skipped and the schedule advances. It does not backfill every missed
  occurrence.
- Scheduled delivery is at-least-once. A rare infrastructure failure can cause
  a fire to be retried, so prompts and external side effects should be
  idempotent—for example, check whether today's report already exists before
  publishing another one.
- A high automation count produces a warning at 20. It is a recommendation,
  not a hard creation limit.

## Officer notices

An officer's optional start notice shows the wake check's closing summary as
short plain text, or says that the check failed or gave no answer. A schedule
or run request is named instead when it started the job. This text is for
the person; it is not passed to the worker.

Three wake checks without a valid answer, or three scheduled checks that
cannot start a job, raise one alert per streak. Busy skips do not count.
The alert opens the wake automation: review its recent jobs, expert, model,
connectors and owner's project access. A good check resets both streaks.
Held officers produce neither alert.

## What a session agent can do

If this session actually has the **Automations & Loops** tool group, it can
list and inspect automations, list their spawned jobs, and prepare an
automation proposal. The default session group cannot save, enable, run,
pause, edit, or delete an automation. Use Cockpit for those actions.

The app guide itself does not grant workflow tools. Check the current tool
list before offering to act.

For an event-driven flow, use an external scheduler or workflow system such as
n8n or Zapier to call the orchestrator API. Do not describe that as a built-in
SRW event trigger.
