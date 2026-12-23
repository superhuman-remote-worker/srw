---
guide_id: sessions.use
content_type: how_to
capability_ids:
  - sessions.permission-mode
  - workspaces.select
journey_ids:
  - sessions.start
  - sessions.resume
---

# Sessions — working with an agent interactively

A **session** is a live, turn-by-turn conversation with an agent. Unlike a
job (which runs off on its own), a session keeps you in the loop: you steer,
the agent works, you see everything as it happens. **Assistant** is the initial
application session default, but an explicit selection, project default,
personal default, or operator-chosen application default can replace it.

Start one from **Sessions → New Session**: pick a title, a **Project** (a
session has one project or none; choose **No project** for none), an expert,
and adjust the agent settings (model, permission mode, tools, connectors) if
the defaults don't fit. Below **Workspace**, **Network** decides what the
session's workspace can reach: **No internet**, **Internet only** or **Home
LAN allowed** (the jobs guide's **Choosing a network** explains each; on No
internet the agent's web tools refuse every call). **Default** names the
project's or the installation's network; anyone may choose a narrower one,
only an administrator a wider one. On eligible deployments a non-default
Nextcloud project's cloud folder can be attached at the **Protected** access level,
which stages the agent's changes to it for review; the level is chosen at
creation. Use the focused protected-cloud guide before relying on it.

A new chat (**New chat** in the rail) starts a session too: type and send,
and the session starts with the defaults. The line above the message box names
the project and the workspace the session will use; both can be changed there.
The project is the one on screen when the chat was opened from a project (its
**New chat** button, or **New chat** in the rail while its page is open),
otherwise the project of the user's last session, otherwise their only project
besides the personal one, otherwise the personal project. **New Session** and
**New Job** start with the same project. A Container named with "because this
Expert uses a shell" means the default would have been Virtual, but the
expert runs commands, which Virtual cannot. If the user has never connected
their cloud, the line also offers to connect it; until then new sessions start
without it. **Settings** in a new chat's header opens the same **New Session**
form and carries the typed text into the session it creates.

## What the session agent can do

Treat the list below as possible session capabilities, not proof of what this
particular session can do. In a broad capability answer, explicitly say that
the current workspace, selected tools in **Agent Settings**, effective grants,
and deployment configuration decide what is actually available. After reading
this reference, use `get_product_capabilities` without filters for a broad
current-session inventory, or with the exact relevant `capability_ids` above
for a focused check. The current tool list and **Settings** panel remain useful
user-visible evidence. Before offering to act, require the exact operation tool
and report that operation's own result. Its action-time checks are
tool-specific; do not infer that it re-fetched every upstream policy merely
because an earlier capability snapshot said `can_execute`.

- **Work with files** when the session uses a Virtual or full workspace.
  Container and VM workspaces add git; None is chat-only. These files,
  `notes/` included, belong to this session: other sessions do not see them,
  and they are not in your cloud storage or the project's knowledge. Work
  that must reach later sessions or other people goes to project knowledge,
  a cloud folder, or a pushed repository.
- **Run shell commands** when a shell-capable Container or VM workspace, the
  expert configuration, and the user's grants all allow it.
- **Research the web** — search, read pages, crawl sites, find and download
  academic papers.
- **Drive a browser** step by step for pages that need real interaction when
  direct browser tools are loaded. Web research can exist without them.
- **Present files on Canvas** and, on deployments that enable it, share the
  workspace browser. Those are session capabilities with their own workspace
  and deployment requirements.
- **Cite as it writes** — sources are tracked and shown inline as numbered
  chips you can click; each says whether its source checked out.
- **Read and write project knowledge** when the project and Knowledge tools are
  attached; read git history only on a git-capable workspace.
- **Create and manage jobs for you when Job Control is enabled** — the
  agent can hand heavy work to the autonomous worker pool (create, check,
  approve, resume, pause, cancel jobs) while you keep chatting. The guide does
  not grant those tools; enable **Job Control** in Settings → Tools, and
  **Job Inspection** for the available status and supervision reads. Check
  the current session's actual tool list.
- **Use skills** — bundled how-to procedures it loads when relevant. The
  **Skills** tool category turns this off or on; with it off the agent sees
  no skill list. An expert that requires a skill before a tool keeps the
  skill loader even when the category is off.

## Permission modes — how much it asks first

- **Read-only** — reads, search, web research, browsing and the Canvas run
  without asking, including the charts the agent draws there; other changes,
  outbound actions and shell commands wait for your approval.
  An inline card shows what the agent wants to do, with **Approve**,
  **Auto-accept** (approve and switch modes), or **Stop**.
- **Auto-accept** — workspace edits run without asking too; irreversible or
  outbound actions (deletes, mail, pushes, database writes, jobs, delegation)
  and shell commands still wait for approval.
- **Autonomous** — everything runs unattended.

Switch modes anytime in the chat's settings panel or with `/readonly`,
`/auto`, `/autonomous`. Higher modes may be restricted by your account's
grants — options you can't use appear disabled. Permission mode controls
approval prompts; it does not add tools or bypass connector, project, or
deployment authorization.

## The chat view

- **Session help** opens from **Help** beside Attach, the question mark on
  phones, or `/help` in the message field. It works before the first message
  and never starts a turn. The guide lists all commands. Once connected, it
  marks commands the current session does not support as **Unavailable here**.
- **Slash commands** appear when you start a message with `/`. The menu
  offers only commands available here. Use ↑ and ↓ to choose, Tab or a tap
  to insert, then Enter on desktop or the action button on a phone to run.
  `/done` ends the session. If files in a cloud folder are not uploaded yet,
  it names them and asks before it ends without them. `/undo` reverts the last turn's file changes in
  a workspace with file history. `/rewind` opens the picker for an earlier
  conversation point. `/upgrade-workspace` requests a larger workspace.
  `/auto`, `/readonly` and `/autonomous` change the permission mode.
  `/silent` and `/verbose` control reasoning and tool detail.
- **Compaction** frees space for the current conversation.
  `/compact` takes optional focus text (`/compact keep the pricing decisions`).
  Sent while the agent is still replying, it waits and runs after that reply.
  Compaction also happens automatically when the **CTX** bar above the
  composer reaches 100%, and the summary stays part of the conversation after
  reloads and resumes. A "Nothing to compact" notice means there was not
  enough older conversation to fold.
  Compaction is a context-window operation, not a durable-recording answer;
  questions about future recall or preserving a project decision require the
  focused **Memory and knowledge** guide.
- **Attachments** can include documents, images, audio and video. Use Attach,
  drag and drop, paste or take a photo on mobile.
- **Voice**: a mic button dictates your message (speech-to-text), and
  finished agent replies have a read-aloud button. Both depend on your
  deployment having voice models configured; the voice and speaking style are
  set in Settings.
- **While the agent works**, use **Queue** for a separate task or **Steer**
  where available to guide the next step. If the turn finishes before the
  agent picks up a steer, it joins the queue. The ↵ mark indicates the
  desktop Enter action. **Stop** interrupts the turn and pauses the queue.
- **Prompt history** starts with editable waiting messages, then earlier
  prompts in this session. Use ↑ at the beginning of the message, ↓ to
  move forward and Escape to restore the draft. Saving a pending edit
  updates the original message in place.
- **Progress**: a collapsible checklist shows the agent's current todos; a
  token-usage panel shows context fill; reasoning and tool calls can be
  expanded or collapsed.
- **Cost**: the figure at the right of the line above the message box is what
  this session's model calls have cost so far, about 3 minutes behind. Pressing
  it says what it covers. A dash means that the cost is unknown (most often:
  no price is set for the model), not that it was free. **Settings → Usage**
  shows everything the user's own sessions and jobs used, by model and
  project. The agent has no tool that reads a cost: when the user asks what a
  chat or a day cost, name these two places instead of guessing.
- **Chat display**: whether reasoning blocks and tool calls start expanded or
  collapsed, the reading width, the text size, and how officer logs fold are
  set in **Settings → General → Chat display**, not inside the session. They
  are saved on this device and apply to every session.
- **Header**: the model and permission-mode badges (each opens **Session
  settings**), the **Canvas** and shared-browser buttons when the session
  offers them, **Settings**, a **More actions** (⋮) menu, and
  **Disconnect**. **Settings** opens **Session settings** (including the
  live workspace and tool controls); when the header is short of room it
  shows only its icon, with the tooltip "Session settings". The menu always
  holds **Copy session ID**; it adds **Citations** once anything is cited,
  **Files** only when the session has a session folder in the cloud, and
  **Git**, **IDE**, or **SSH** when the workspace provides them. A session
  without a session folder has no **Files** entry anywhere.
- **New chat screen**: above the message box, the user's legion shows their
  work at a glance. Each project is a frame with its officer alone in the
  first row; each job and automation of the user's projects and each of
  their own sessions is a dot in the colour of its model, and a ring marks
  one that is working or waiting for the user. Hovering over or focusing a
  dot names it, clicking opens it, and the round **i** button names the
  colours. **+N** and the **All projects** frame open the whole legion,
  where each project has a **List**. **Settings → General → New chat
  screen** (**Show your legion**) turns it off for the account and shows
  starter prompts instead. Administrators choose model colours in
  **Settings → Models → Catalog**.
- **Downloads**: a workspace file link the agent writes in chat downloads that
  file when tapped; the Canvas toolbar has **Download** for the presented
  file.

## Change this session while keeping the conversation

1. While connected, choose **Settings** in the chat header, or click the
   model or permission-mode badge in the header. **Session settings** opens
   beside the conversation.
2. In its **Settings** tab, change **Workspace**, permission mode, narration,
   model, temperature, or the model's supported reasoning level. The **Tools**
   and **Connectors** sections are in the same tab. The live pane has no
   Advanced tab. A model of another family starts with its own defaults: a
   line under the model says how many settings were reset, and **Undo** brings
   them back. New Job, New Session and the Expert editor do the same.
3. Enable the tool category the task needs, such as **Browser**, **Shell**,
   **Canvas**, or **Job Control**. The panel shows the session's resolved
   categories and a reason for unavailable or locked choices. Browser and
   Shell are workspace- and grant-dependent; an upgrade may be needed first.
4. Changes apply automatically starting with the **next response**; there is
   no separate Save button. A change during a response does not add tools to
   that response. Check any reported error, wait for a workspace upgrade to
   complete if requested, then send the agent a follow-up to continue.

For a Virtual session that needs a shell, choose **VM** in **Workspace** when
VMs are allowed and confirm **Upgrade**; existing files carry over. A Virtual or None
session served by the shared executors can also choose **Container** and
upgrade in place, and can also choose **VM** (or send `/upgrade-workspace vm`)
to move to a VM in place when VMs are allowed; a session whose Container choice
says **not available in this session** can't, so start a new Container session
when you need one (for example, for the direct or shared browser). Then check
the needed tool category under **Tools**. If the Workspace choices say **not
available in this session**, this session cannot change workspace in place:
start a new session with the needed workspace instead. Use the focused
`permissions-and-availability` guide for grants, other tiers, and locked
controls, and `canvas-and-browser` for browser setup and shared login.

Workspace changes are upgrade-only; use a new session to move down to Virtual
or None. Expert, project, network, and Protected Cloud mode are set at
creation; **Session settings** shows the network as a locked row. A session on
**No internet** can't move to a VM; start a new session on a network with
internet access when it needs one.
Most eligible connectors can be added or removed live; some attachments are
fixed for the session. Read `datasources` for attachment limits. Session
Settings changes this conversation; account defaults for future sessions
live under **Settings → Sessions**.

## Session lifecycle

Sessions idle out after a period of inactivity (default 30 minutes) but are
not lost: resume any session from the Sessions list. Ended sessions show a
resume card in the chat. Rename sessions inline from the list or chat header;
delete them from the list.

If a session says that its VM failed, opening it again does not help: end the
session and resume it, and it starts with a new VM.
