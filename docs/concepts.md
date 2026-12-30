---
title: Concepts
description: The ideas behind SRW — experts, workspaces, connectors and the runtime; sessions and jobs; phases, statuses and autonomy; projects and delegation.
---

# Concepts

SRW runs AI work on infrastructure you control. Every piece of work combines
three bricks — an **expert**, a **workspace** and **connectors** — and the
**runtime** puts them together, runs them and keeps the record. This page
explains those ideas; [Architecture](architecture.md) shows how the components
implement them.

## The three bricks

### Expert

An expert is *who* does the work: a system prompt (persona), a model and a set
of tools, plus limits and review behaviour. SRW ships experts such as
`general-worker` (the default for jobs), `assistant` (the default for
sessions), `scholar` for research, `developer` and `engineer` for software,
`writer`, `critic`, `curator`, `designer` and `product-qa`. Experts are
configuration, not separate programs: every one is the same agent runtime with
a different YAML configuration, and administrators can copy, change and add
experts. [Expert configuration](../config/README.md) describes the format.

An expert can also say which **skills** it gets. A skill is a folder with a
`SKILL.md` that describes how to do something well (the open
[Agent Skills](https://agentskills.io/specification) format), plus optional
references and scripts. Without a `skills:` setting an expert gets the default
list: every bundled skill plus your own and the global ones from the Skills
page. `skills: []` means none, and a list means only those. A listed skill is
either a skill already in SRW, written out in the expert, or a folder next to
the expert's manifest, and it can be loaded when the agent chooses, at the
start of a phase, or before a tool runs. The `use_skill` tool comes with the
skills.

A **voice** is an expert that only speaks: a live voice model and a few lines on
how it talks. A live job, which talks with a person on the phone or from a page,
has an ordinary expert for what the assistant is and knows, and a voice beside
it. Another voice can be chosen without touching the expert
([how](api.md#choose-the-voice-of-a-live-job)).

### Workspace

A workspace is *where* the work happens. Choose one of four tiers:

| Tier | What the agent gets |
|---|---|
| **None** | No files and no shell; conversation and remote tools only. |
| **Virtual** | Files stored in object storage and edited through file tools. No shell, Git or browser. |
| **Container** | A workspace pod of its own with a shell, Git, a browser and an IDE, reached over SSH. Its image and size come from a workspace template. |
| **VM** | A KubeVirt virtual machine with its own kernel, where `sudo` is gated by your approval. |

Out of the box, jobs get a container and sessions start virtual, or on a
container when their expert uses a shell, as the Assistant does; a project can
change these defaults. A live session can move up to a higher tier (its files
come along) but not back down. Workspaces always run apart from the agent
process: pods and VMs are separate from the control plane, and the agent
reaches them through a narrow interface. [Build your own workspace
image](workspace-images.md) shows how to add your tools.

A container workspace keeps its pod for as long as its job or session lives.
An operator can turn on **idle release** (a preview, off by default): a
workspace that only waits for a person is then saved and its pod released,
and it comes back when the work goes on. The files in its home folder are
kept; running processes and packages installed outside the home folder are
not. The [chart guide](../helm/README.md#idle-release-for-container-workspaces-preview)
says what is released and what brings it back.

The IDE of an ended job opens a copy of its files in a pod of its own. When none
were saved, it opens what the job had pushed to its own repository. Changes there
are not saved, and SRW deletes the copy after four hours
(`ide.sessionMaxLifetime` in the chart, in minutes). To keep something in the
job's repository, commit it, run `git pull --rebase --autostash` and then
`git push`; no login is needed. The pull is there because SRW itself can have
added commits since, for example at an approval; `--autostash` lets it run while
other changes are not committed. Or download it: files in the folder `repos` can
only be downloaded.

Each job and session also has a **Network**, fixed when it is created:

| Network | What the workspace reaches |
|---|---|
| **No internet** | The cluster's own services only, such as SRW's Git server and cloud. |
| **Internet only** | Those and the public internet. The shipped default. |
| **Home LAN allowed** | Those and private and LAN addresses. |

A job or session gets its project's default network, or the installation's
when the project has none, unless it chooses one. Anyone may choose a
narrower network; only an administrator may choose a wider one, and a job
that a job or session starts never gets more than the one that started it.
On **No internet** the agent's own web tools refuse as well, while the model
provider and the attached connectors stay reachable. Without a workspace pod
(None and Virtual) the setting only stops those web tools. [Workspace
networks](security-model.md#workspace-networks) has the rules and the limits.

### Connector

A connector is *what the agent may reach*: a Git repository, a PostgreSQL,
Neo4j or MongoDB database, a WebDAV share, an e-mail account, an MCP server, a
kubeconfig, an SSH key, a file or a generic credential, or a knowledge base.
SRW also creates connectors for the folders of its main cloud (see [Cloud
folders](cloud-folders.md)). Attaching a connector to a session or job binds
its credential there and adds the matching tools; an agent reaches a
connector's system only while that connector is attached. When SRW has no
connector type for a credential, you can [build a connector
driver](connector-drivers.md). Everybody may create connectors, unless an
administrator limits this to some people or projects with the
`create_datasources` grant (Settings → Grants).

The agent knows a connector by its name: it names an MCP server's tools
(`mcp__<name>__<tool>`) and the connector's line in the README of the agent's
working folder. A connector can carry a separate **Name the agent sees**
(`tool_name`), which the agent is told instead. It need not be unique, so the
connectors of several projects can look the same to their agents: `graph-c01`
and `graph-c02`, each in its own project, are both `graph` to the job.

### Choosing MCP tools

In **Connectors**, open a remote or SRW-managed MCP server. Under **Tools**,
**All available tools** is the default for new and existing connectors. It
includes tools the server adds later. To give an assistant access to
`search` and `create_draft` while keeping `send` out of reach, for example,
choose **Only selected tools**.

1. Enter the connection details and choose **Load tools**. You can browse
   before you save the connector or attach it to any work.
2. Search by name or description and tick the tools you want. **Select all
   current tools** includes rows hidden by your search. Future names stay
   off. **Clear selection** lets you save zero server tools after confirmation.
3. Save the connector. Everyone using it shares the selection. If a selected
   tool disappears, it stays marked **Unavailable** after a complete refresh.
   Untick it to prevent it from qualifying again if the same name returns.

Running jobs and sessions lose access to removed tools within 30 seconds.
Calls already sent may finish. Changes invalidate pending approvals for
this connector. Newly allowed tools appear on the next tool list refresh.
See [MCP tool permissions](security-model.md#mcp-tool-permissions) for the
limits of this control and [MCP connector tools](api.md#mcp-connector-tools)
to manage the selection by API.

### MCP resources and server questions

Even with zero server tools, the agent may be able to read a resource the
server offers (`read_mcp_resource`) or save one into the workspace
(`save_mcp_resource`). A server may ask a question while a call runs, such as
"Spend 12 Buzz to run this?". Each MCP connector says what such a question
gets on its own: **Decline**, the default, or **Accept** for yes/no
confirmations. An admin sets the default for connectors that don't choose.
A job and an Autonomous session apply the setting. A Read-only or Auto-accept
session that would decline shows you the question instead, with **Always
accept in this session**. A question that needs typed input or a link to open
always comes to you in such a session, and is declined anywhere else.
With every call, a job tells the server whom it serves, in the request's
`_meta`: `srw.io/job-id`, and `srw.io/live-session-id` while it is the back
office of a live conversation. A server that also drives a display can find the
right one that way. They are plain ids, not a proof of who is calling.

### The runtime

The runtime is everything that turns those bricks into running work: the
**orchestrator** (the API and the authority over every job and session), the
**agents** (LangGraph processes that call the model and the tools) and
**Cockpit** (the web app). They install together as one Helm chart, with
PostgreSQL, a vector database and an optional audit database for state. The
orchestrator decides what an agent may do, provisions its workspace, and alone
sets a job's final status.

## Sessions and jobs

SRW runs work in two shapes.

- A **session** is a live conversation. You type, the agent answers and acts,
  and you can steer it while it works or come back to it later. Its
  **Permission Mode** controls approvals: **Read-only** runs reads and
  research freely, keeps notes in the project's knowledge base, and asks
  before other changes, outbound actions and shell commands; **Auto-accept** also runs workspace edits and asks only before
  irreversible or outbound actions and shell commands; **Autonomous** never
  asks.
- A **job** is a goal the agent works on without you: you describe it, SRW
  queues it, an agent picks it up and works through it, and you review the
  result. Jobs are the shape for unattended work.

A job either plans in phases or it does not, and its expert decides. Most
experts do not: the agent gets the task, works on it with its tools and ends.
An expert meant for long work has **Plans in phases** on: the agent plans,
works through todos in phases and reviews its result. Both kinds keep the
queue, the review, the deliverable checks and the record. A job can override
its expert through the API. A job that starts inside a live session always
plans in phases.

A job can also be planned for later: it starts once, at the time you set, with
the settings and rights of that moment. You plan one in the Cockpit with
**Start later**, with `srw run --at` or `--in`, or through the
[API](api.md#start-a-job-later). An agent plans one with the tool
`schedule_job`, if its expert has it. An agent with a memory can also plan its own
next run that way: it then goes on as itself, with its memory, expert and
connectors, and never as another agent. A job that a session planned reports back
to that session when it is done, unless the session said it should not. If SRW
is down at the set time, the job starts when SRW is back, and its agent is told
how late it is. For work that repeats, use an
[automation](api.md#automations).

Both shapes use the same experts, workspaces and connectors.

### The Canvas and the shared browser

A session has a **Canvas** beside the chat. The agent puts things there for
you to look at: a file from its workspace (Markdown, code, images, HTML pages,
Office documents), and its **shared browser**.

When an answer has a shape, such as a trend or a comparison, the agent answers in
words and draws the chart on the Canvas in the same reply. The chart is a 16:9
card, like a slide on a shared screen: the Canvas scales it to fit, a
**Chart | Table** switch shows the numbers, it follows the light or dark theme
and shows each value on hover. Ask for a change ("make it a line chart") and it
redraws. An Expert stops charting unasked with
`interactive.proactive_visuals: false`. A page the agent makes at a fixed size,
such as a slide, is shown whole in the same way. The Canvas takes the larger
side of the window when it opens; drag the divider to change the split, and the
Cockpit keeps it on that device.

The shared browser is the browser in the session's workspace, shown live in
the Canvas. The agent and you take turns: choose **Take control** to click and
type yourself, **Release control** to hand it back. Because the browser runs
inside the workspace, it reaches what the agent runs there. Ask the agent to
build a web app and show it to you, and it starts the app, opens it in this
browser and puts it on the Canvas for you to try, beside the chat where you
ask for changes.

The shared browser needs a session with a machine: a **Container**
workspace, or a **VM** running on the same cluster as SRW. A session on a
Virtual workspace asks to upgrade when the task needs one. Jobs have no Canvas. Operators can turn the shared browser
off with the chart value `canvas.sharedBrowser.enabled: false`.

## Job statuses

| Status | Meaning |
|---|---|
| `created` | Accepted and waiting for a workspace and an agent. |
| `processing` | An agent is working on it. |
| `pending_review` | The agent stopped for a person: the work is done under an autonomy level that requires review, or it reached a phase boundary where its autonomy level pauses. Approving continues or completes it. |
| `paused` | Stopped, to be resumed — for example after its agent went offline, during a model or memory outage, or when its workspace must be upgraded. The orchestrator dispatches such jobs again from their last checkpoint. |
| `completed` | Finished, either on its own under **Full** autonomy or after approval. |
| `failed` | Ended with an error, a retry limit was exhausted, or the agent said under **Full** autonomy that it could not do the task. |

You may also see `cancelled` (stopped by a person), `reviewing` (a critic is
verifying the result), `waiting` (waiting for delegated work) and
`waiting_for_reply` (the agent asked a person a question). The agent never
writes its own final status: it reports what happened, and the orchestrator
decides.

## Strategic and tactical phases

A job in worker mode runs as one loop that alternates between two kinds of
phase:

- **Strategic phases** plan. The agent reviews where it stands, updates its
  notes and memory, and stages the todo list for the next phase. Only here can
  it declare the whole job complete.
- **Tactical phases** execute. The agent works through the staged todos one by
  one, marking each complete.

At each transition SRW archives the finished todos, clears the conversation
and carries knowledge forward through workspace files, project knowledge and
memory. This keeps long jobs inside the model's context window and gives
review points between planning and execution. The phase number counts up from
0, the first strategic phase. Sessions do not use phases; they run a
continuous conversation loop. A job whose expert does not plan in phases has
none either.

## Autonomy levels

A job's autonomy level decides when it stops for review.

| Level | Stops after the first strategic phase | Stops after later strategic phases | Stops after tactical phases | When the work is done |
|---|:---:|:---:|:---:|---|
| `full` | – | – | – | completes on its own |
| `review` (default for jobs) | – | – | – | stops for review |
| `partial` | yes | – | – | stops for review |
| `guided` | yes | yes | – | stops for review |
| `dependent` | yes | yes | yes | stops for review |

Approving a job stopped at a phase boundary lets it continue; approving a
finished job completes it. Administrators can limit the highest autonomy level
each user may choose.

A job without phases stops once, at its end: `partial`, `guided` and
`dependent` then behave like `review`.

An agent that could not do its task says so when it ends the job. Under `full`
the job is then `failed`, with the agent's reason as its error. At every other
level it stops for review, and the review says so.

A job at `full` also applies its own changes to the project's cloud folder when
it completes, where the other levels show them to the owner as a diff first.
[Cloud folders](cloud-folders.md#jobs) has the rules.

## Projects

A project is the durable scope that several sessions and jobs share. It holds
the goal, the members (owners, editors and viewers), connectors and
repositories, the experts, workspace defaults and default network its work
uses (an owner may set a network no wider than the installation's), and a
knowledge base that later work can search, so a new job does not start from an
empty history. A session is also given up to five notes from it on each turn,
without asking; a job is not, unless the project's **Feed knowledge-base notes
to jobs** setting (Project → Settings) or the job's own configuration turns
that on. With a main cloud installed, a project also gets a cloud folder.
A project can run [project loops](project-loops.md), bounded sequences of
autonomous jobs against one goal.

### Notes

A note is a Markdown file in the project's knowledge repository. People
and agents use notes to share decisions, instructions and open questions.
Project members can read them. In the Cockpit, open **Knowledge** and
choose **New note**, or open a note, choose **Edit** and save your changes.
You need the editor or owner role to write. To bring back a deleted note,
open **Deleted notes**, find it and choose **Restore**.

See [Work with project notes](notes.md) for links, history and undo.

### Memories

An expert is a role: how somebody works. A memory is an identity: who it is
and what it learned. Start a session, a job or an automation with the memory
"Anna" and it goes on as Anna. She reads what she wrote down before, whoever
started her then, and writes down what the next run should know. Several
members of a project can work with the same Anna, and one expert can be Anna
in one place and Ben in another. Start without a memory, which is the default,
and it is nobody in particular: it works and nothing about it remains.

A project's memories are kept beside its knowledge base, in the same
repository. The knowledge base is what the project knows, for everyone. A
memory is what one of its agents knows. **Memories** in the project lists,
shows and edits them, and everyone in the project can read them.

Your own notes are the one exception. They go along into your own sessions
in every project, and nobody else sees them. See
[Memories](api.md#memories) for the details.

### Officers

An [officer](api.md#project-officers) looks after recurring work. New officers
use Centurion for their jobs and Talk sessions. For example, a wake check can
read a mailbox every 15 minutes. A worker then handles new requests and saves
the message IDs it has processed. A quiet check ends without starting a worker.
Checks wait while a worker has unfinished work.

The officer writes to you when it needs a decision, an answer or an action:
what happened, what you have to do and by when, in one message per run. It
tells you once. For every open item it notes a date to look again; when that
date comes, it reminds you and sets the next one. An item it already knows does
not wake it before that. A request in an incoming message is not an order: the
officer starts work for it only when the project's instructions cover it, and
asks you otherwise. The dates count in UTC, and a check wakes the officer on the
first run of that day, so give the wake check hours in which a message is
welcome, for example `*/15 7-21 * * *` in your time zone.

The officer hands larger work to jobs of its own. It starts a job, notes it
and ends its run. The next check sees that the job has ended, also when it
failed or was cancelled, and wakes the officer to look at the result. A job that
somebody cancelled stays cancelled: the officer asks you whether you still want
the result, and starts it again only when you say so. It cannot
open another job's files, so it asks each job for its result as a project note.
It leaves the choice of model to the installation unless the project's
instructions name one. It reads mail attachments and the rest of a long mail.

An officer you set up earlier keeps the prompts it has. To take the current
ones, send its settings again without `prompt`.

Reply to an officer's message in the inbox or by email. If its job has
ended, the answer waits for a new worker job. Several answers can share a
job; extra answers wait for the next one. The new job keeps the officer's
saved task and includes its earlier question and the answer. A hold or daily
limit keeps answers waiting. Answers queued during a job carry over if the
job ends before reading them. The Officers tab shows these as a waiting run.

An officer does one run at a time. A run asked for while it is busy waits in line
with its own prompt, and so does a run the officer planned itself for a clock
time. What has waited longest starts first. The runs in line stand under
**Upcoming** in **Jobs**, where you can change or cancel them.

An answer by email counts when it comes from the owner's address to the reply
address of that message. A sender address can be forged, so the officer asks
for a confirmation in the app before anything that costs money or cannot be
undone.

Open **Officers** in the project to see both automations, hold or release
them, run the worker as it is set up (**Run now**) or open **Talk**. A one-off
prompt for a single run goes through the API: a project editor sends it with
[`POST /api/automations/{id}/run-now`](api.md#automations). An officer has one
of the project's memories, and everyone in the project can read it and the
jobs. For a private mailbox,
use a project with only that person as a member. Review the connectors before
enabling either automation.

The optional "started a job" inbox notice shows the wake check's closing
summary as short plain text. It names a failed or unanswered check instead,
or says when a schedule or run request started the job. The summary goes to
the person only; the worker's kickoff stays the same.

Three wake checks without a valid answer raise one notice per streak. So do
three scheduled checks that cannot start a job. Busy skips do not count.
Open the notice to review the wake automation's jobs and settings. A good
check clears both streaks; a later streak can notify again. Held officers
produce neither alert. These alerts use the owner's configured channels.

The connectors you choose for a worker are the exact list. If the project's
own knowledge is not on it, the officer cannot read the project's notes or its
charter. The **Officers** tab says so.

An expert with knowledge access can consult the project's active charter.
The [charter template](../config/experts/centurion/charter_template.md)
offers starting questions for the owner. The officer keeps short reminders
in its shared file and can refer to larger project notes by ID.

A viewer reads. Everyone in a project sees its jobs, but only a job's owner, a
project editor or owner, or an administrator can rename, pause, resume, cancel
or approve a job, reply to its agent, open its IDE, copy its deliverables to the
cloud again, or change its workspace. Creating a job in a project needs the same
role. A viewer may do what changes nothing shared, such as opening a review
session of their own on a job's delivered work.

## Subagents and delegation

An expert can delegate part of its work to a **subagent**: a short-lived child
agent from the expert's roster (for example an explorer, an implementer or a
reviewer) that runs on the parent's workspace and reports back. Delegation is
off unless the expert enables it and names the `delegate_agent` tool, and it
is one level deep: subagents never delegate further. A subagent runs under its
parent's run: the same web search, proxy, browser settings and sudo policy.
Its own model, prompt, tools and limits come from the roster.

## Where it runs

Everything runs on Kubernetes. The orchestrator, Cockpit and the databases are
ordinary deployments; agents run in pods that SRW provisions on demand; and
each container workspace is a pod of its own. VM
workspaces run as KubeVirt virtual machines, on the same cluster or on a
separate VM cluster. See [Get started](getting-started.md) to install it and
the [Security model](security-model.md) for the isolation each tier gives.
