---
guide_id: sessions.permissions-and-workspaces
content_type: how_to
capability_ids:
  - sessions.permission-mode
  - workspaces.select
journey_ids:
  - sessions.configure-permissions
  - sessions.choose-workspace
---

# Permissions, grants, workspaces, and unavailable features

“SRW supports this” and “this session can do it now” are different claims. A
feature can be:

1. implemented in the running product;
2. enabled and configured on this deployment;
3. allowed by the user's effective capability grants;
4. selected by the expert/session and compatible with its workspace;
5. connected to the required project or connector; and
6. ready and present in the agent's current tool list.

The app guide explains those layers but does not itself inspect current flags,
grants, attachments, services, or loaded tools. For a current-state question,
the agent first reads this reference and then uses
`get_product_capabilities` with the exact relevant `capability_ids` from the
reference when that tool is available. The result is an advisory, time-stamped
observation, not authorization. If the tool is unavailable, partial, truncated,
or does not cover the requested fact, the affected state is unknown. An exact
disabled-control reason, current Settings value, or resource readiness shown
by Cockpit can still provide user-visible evidence; do not turn a missing tool
alone into a diagnosis.

## Permission mode is the approval policy

Sessions have three modes, from most to least careful. Each tool
declares what kind of effect it has, and the mode decides which kinds ask:

- **Read-only** runs reads freely — files, search, git history, the knowledge
  base, web search, fetching pages, browser navigation — and the agent's own
  task and canvas bookkeeping, including the chart pages it draws on the Canvas
  under `output/charts/` (never over a page someone changed). It also writes,
  changes and archives notes in the project's knowledge base. It asks before
  anything else that changes files or data, acts outside the workspace, or runs
  a shell command.
- **Auto-accept** also runs workspace edits freely (writing, editing, moving
  files, commits). It still asks before irreversible or outbound actions —
  deleting files, sending or drafting mail, pushing, database writes, starting
  or controlling jobs, delegating to a subagent, tools of an MCP server that
  do not declare themselves read-only — and before shell commands.
- **Autonomous** runs every tool without per-call approval.

Read-only asks rather than refuses: approve a change and it runs. It is not the
same as a connector's read-only access level, which binds no write tools at
all. A delegated subagent runs unattended once its delegation is approved.

A question an MCP server asks during a tool call, such as a cost
confirmation, follows its connector's own setting. Read-only and Auto-accept
show it to the user when that setting would decline it; Autonomous applies the
setting. The `datasources` topic has the details.

New session experts default to Read-only unless an account, expert, or
per-session setting overrides it. Change the current session from its header
**Settings** panel; change the account fallback under
**Settings → Sessions → Permission Mode**.

Permission mode does not add tools, attach connectors, make a service healthy,
or bypass authorization. Autonomous means “do not ask for each tool,” not
“ignore access controls.” Every real operation still enforces its own user,
project, connector, deployment, and safety checks. A user's
`permission_mode` grant is a ceiling; modes above it are unavailable even if
an expert requests them. The built-in ceiling allows Autonomous; an
administrator can narrow it to Auto-accept or Read-only.

## Capability grants are restrict-only ceilings

For non-admin users, effective grants combine global, project, and user scope.
More specific grants cannot widen a restriction imposed above them, and when
several values apply the most restrictive result wins. A session belongs to one
project or none.
Admins bypass this grant policy, but not deployment kill switches, missing
services, ownership checks, or other operation-specific authorization.

Grants that only let the user's own agent get work done in its own workspace
are on by default: `personal_default_experts`, `vm_workspace`, `shell_tools`,
`delegation`, `catalog_authoring`, `datasource_tools` and `browser`, with the
`permission_mode` ceiling at Autonomous, the `autonomy_ceiling` at Full and
every model selectable. The others
are off by default. An administrator turns a default off with a global, project
or user grant set to off. `create_datasources` is off by default, too, but SRW
ships with a global grant that allows it, so everybody may create connectors
until an administrator limits it. The current grant catalog covers:

- `personal_default_experts` — set or fork personal default experts;
- `vm_workspace` — select or upgrade to a VM workspace (VM templates need it).
  The installation must also support VMs, and an administrator can switch VM
  workspaces off for everyone;
- `shell_tools` — load shell tools;
- `delegation` — enable subagent delegation;
- `public_datasources` — publish a connector to all users;
- `create_datasources` — create connectors. To allow it to some people only, an
  administrator sets it to **Inherit** at Global, not to **Deny** (a Global Deny
  beats every person and project), and allows those people or projects. Without
  it, a user still uses, edits, attaches and deletes the connectors they have;
- `email_autonomous_send` — allow fail-closed unattended email sending;
- `datasource_tools` — load connector-backed tools;
- `browser` — load the agent's direct browser tools;
- `catalog_authoring` — let the agent create and update the user's own experts,
  skills, and automations. The writes are owner-scoped by the same endpoints the
  UI uses, so bundled and global entries stay read-only, and a new automation is
  created switched off;
- `unattended_operations` allows project loop starts and officer setup. A
  project owner or administrator needs this grant to create an officer.
  Members can still use **Officers** to inspect existing work. Without
  the grant, the **Loop** tab is hidden.
  Reading loop state, pausing and stopping remain available.
- `custom_harness_images` — run an admin-approved custom harness image
  (`manifestHosting.approvedImages`) as a generic manifest Job. Admins bypass
  it;
- `complete_unmerged_pr` — approve or auto-complete a job whose delivered pull
  request has not been merged. Without it, a job that opened a pull request stays
  in review until that pull request lands: approval is refused, and a job that
  would complete itself is routed to review instead. Merging the pull request is
  the normal way past this, not the grant;
- `model_selection` — restrict the models a user may use, helper models
  (auxiliary, vision, speech, read-aloud, search, fetch, image, live voice)
  included; embedding and rerank models are always allowed. An empty list
  allows none;
- `autonomy_ceiling` — cap worker-job autonomy. A Job still starts at Review
  unless the user or the expert picks more; and
- `permission_mode` — cap session permission mode.

An unavailable choice may be greyed out with **Requires a capability grant**.
Model pickers are the exception: a model you may not use is not listed at all.

## Models only some people may use

An administrator can restrict a catalog model to chosen users and projects
(**Settings → Models**, the model's **Access**). A restricted model is listed
and runs only for the people on its list, for jobs and sessions in a listed
project (as its owner or editor), and for administrators. It works together
with `model_selection`: a user needs both, and neither widens the other.
Embedding and rerank models are never restricted.

- **What you see.** Pickers list only the models you may use in the project you
  chose. A value that was set before and is no longer yours to use shows as
  "not available to you".
- **Your defaults.** A default model, helper model or voice you may no longer
  use is skipped for the next model you may use, and the job records a notice;
  a job whose expert or settings name such a model as its main model is
  refused when it starts, naming the model.
- **Removing someone.** It takes effect when their job next starts or resumes,
  their session next attaches, or their next voice request — never mid-run.
- **System defaults.** A restricted model can't be a system default. Pick
  another default before restricting a model that is one.
Administrators manage scoped values under **Settings → Grants** (Administration
group). Changing the UI does not replace server enforcement: session creation,
attachment, provisioning, dispatch, and individual actions recheck the
applicable policy.

## Choose the workspace for the work

Workspace templates are edited under **Customize → Workspaces**: Shared templates
by admins only. A project's templates can be changed by admins and by project
members with the editor role, and not in an archived project. VM templates need
VM permission.

A new session or job picks its workspace in the **Workspace** field of
**Sessions → New Session** or **Jobs → New Job**. Its **Default** entry follows
the project's default, then the installation default. The shipped installation
default is Container for jobs and Virtual for sessions; an operator can change it.
Where a session's default is the installation's Virtual, an expert with shell
tools (the Assistant has them) starts on a Container instead, when the user may
use one; the entry then reads **Container (because this Expert uses a shell)**.
A project whose sessions are set to Virtual keeps them there, and so does
choosing **Virtual** in the form.

| Workspace | What it provides | Important limits |
|---|---|---|
| **Virtual** | Fast file tools without starting a workspace container; the files are kept in SRW's own storage between turns and resumes; file Canvas can work when the backing store is materializable by the orchestrator | No shell, direct browser, git, repository checkout, live application, or shared browser. Its own files are not in your cloud storage; the agent hands you one as a link in chat. Attached Nextcloud folders (a project folder at Read-only or Read-write, My cloud, the session outbox) are reached at `cloud/<name>` with file tools; a Protected folder, or a cloud without the Virtual delivery yet, needs a Container. A process-local development store cannot be presented on Canvas. |
| **Container** (`sandbox` internally) | Isolated files plus shell, git, repository checkout, and direct browser support; the current Protected Cloud session path also requires this tier | Slower cold start. Individual tools still depend on the expert, tool selection, grants, and service configuration. This is the proven live-app/shared-browser path. |
| **None** | Chat with no workspace | No workspace file, shell, direct browser, git, or repository tools. Web research, databases, and knowledge may still work when independently configured and attached. |
| **VM** | A full per-session virtual machine for work that needs VM isolation or sudo/root access | Per-session opt-in only; never a saved default. Requires the `vm_workspace` grant, operator enablement, and an available VM provisioner. On a VM running on the same cluster as SRW, the Canvas and the shared browser work as on a Container (saving Canvas files needs the server's VM remote operations; otherwise they are view-only); over a tailnet they do not. |

A running session's **Session settings** panel (**Settings** in the chat
header, or behind the model or permission-mode badge) shows
**Workspace** in its main **Settings** tab. A running Virtual session can
upgrade to a VM when its owner has
the `vm_workspace` grant and VMs are enabled: choose **VM**, then confirm
**Upgrade**. The session keeps its conversation and carries existing files
over. Wait for provisioning to complete before checking the newly available
tools. A session that can't upgrade to a Container in place says **not
available in this session** on that choice. None currently shows a fixed
workspace value in this selector; start a new Container session when no
upgrade action is offered. Some sessions cannot
change workspace in place at all: their Workspace choices say **not available
in this session** and `/upgrade-workspace` is refused. Start a new session with
the needed workspace then.

A Virtual or None session served by the shared executors (the default when
stateless sessions are on) can also upgrade to a **Container** in place, when
the installation tracks workspace startup: choose **Container**, or send
`/upgrade-workspace` (or `/upgrade-workspace <container template>`). If a
response is running, the upgrade starts after it. The session keeps its
conversation; the next message runs in the container, with the earlier files
copied in (files under a cloud folder come back from the cloud). The progress
card in the chat says how many files that is, when it is known. If the
container never starts, the chat says **Workspace upgrade failed** with the
reason: End the session and start a new one; your files are kept.

These sessions can also upgrade to a **VM**, in place: choose **VM**, or send
`/upgrade-workspace vm` (or a VM template's name). The upgrade starts only
while the session is idle. The chat then says "Moving this session to a VM
workspace (the session reconnects first)…": every open tab reconnects to a
dedicated agent, the VM starts and the files are copied over; a cold VM can
take several minutes. Ending the session before its VM is requested cancels
the upgrade; after Resume, ask for it again. A file over 100 MB isn't copied:
it stays in the old storage, and the chat names it when the upgrade finishes.
If the agent is lost before the copy is recorded, the next one copies again
before the session is ready, leaving out files under a cloud folder (they stay
in the cloud and in the old storage). If VMs are off
the request is refused with "VM workspaces aren't available on this
installation." A session on the **No internet** network can't move to a VM
either: "A VM workspace can't run on the `no-internet` network yet. Choose a
container workspace, or a network with internet access." If the upgrade fails or is interrupted, the chat says so and
your files stay in the old storage: the session keeps working until its agent
restarts, then End it and start a new one. Only one upgrade runs at a time, and
nothing moves back down.

Workspace changes are upgrade-only: to move down to Virtual or None, start a
new session. A workspace upgrade does not automatically enable a missing tool
category. If `request_workspace_upgrade` is currently visible, the agent can
use it to present a container or VM upgrade request for the user's decision;
when SRW would refuse the upgrade, the tool says why and nothing is shown to the user. It
does not provision the workspace or automatically resume work; the user can
send a follow-up message after the upgrade completes.

## Tool selection and live changes

At session creation, **Agent Settings** shows the tool categories allowed by
the selected expert and workspace. Direct Browser, Shell, Git, connectors, and
other categories can still be removed by backend or grant checks.

For an already-running session, open header **Settings → Tools**. The list
reflects the session's resolved tool categories, including **Browser**,
**Shell**, **Research**, **Git**, **Canvas**, **Skills**, **Job Control**, **Job Inspection**,
**Experts & Skills**, and **Automations & Loops** where applicable. Live editing
is not limited to the older four application groups. **Author Experts &
Automations** is a separate category with its own grant.

Rows can be on, off, or unavailable with a reason. Some tools are supplied by
the runtime or a connector and cannot be switched off through the category
checkbox. Use the row's explanation; a locked checked row is not a disabled
capability. If the panel cannot obtain a current resolved inventory, its
fallback list does not prove the tools are loaded.

Model, temperature, supported reasoning level, permission mode, narration,
tool selection, delegation settings, and eligible connector changes apply
automatically starting with the **next response**. There is no Save button.
Read any error instead of assuming the change succeeded. A current response
keeps its original tool list; send a follow-up after the change to continue
with the updated tools. Changing the model, tools, or connectors can reset the
conversation's prompt cache, making the next response slower. A checked group
is a request to load its tools, not proof that every operation is ready.

Expert, project, and Protected Cloud mode remain creation-time
choices. Connector-specific live limits are in `datasources`.

## Diagnose a missing capability

Use the narrowest observable check:

1. **Check the live capability observation.** For the capability IDs listed in
   this reference, distinguish build, deployment, user, and session results;
   preserve partial or unknown layers.
2. **Look for the actual operation or Cockpit action.** A capability snapshot
   does not authorize an operation. If the exact operation tool is not
   currently visible, explain how to enable it or give the user the reviewed
   UI steps; do not claim to execute it now.
3. **Read the control's reason.** A grant tooltip, workspace-required message,
   connector readiness state, or deployment-disabled message identifies a
   specific layer.
4. **Check the current session Settings.** Confirm the tool group and workspace;
   apply a supported upgrade if the work needs shell, git, repository checkout,
   direct browser, or shared browser.
5. **Check scope and attachment.** A connector existing in **Connectors** does
   not mean it is attached to this session or project, and “Testing” is not
   “Ready.”
6. **Escalate deployment state.** Hidden feature-off controls, missing
   transports, unavailable provisioners, and service failures need an
   administrator.

Do not recommend switching to Autonomous as a cure for a missing tool or grant.
It changes approval prompts only.

Finish the diagnosis with the smallest actionable next step: a workspace
upgrade, a named tool toggle, a connector attachment, or an administrator
checking a specific grant or service. Keep useful preparation moving while
that step is pending. A permission restriction is not a reason to route
around the same restriction through another tool.
