---
guide_id: workspaces.files-and-results
content_type: explanation
capability_ids:
  - workspaces.select
journey_ids:
  - workspaces.find-results
---

# Files, git, cloud, and citations — where work lives

Agents can work with isolated files, but the available storage, git, and IDE
surfaces depend on the workspace tier. Deliverables can also flow to shared
cloud storage.

## The agent workspace

Jobs and sessions with file tools commonly use a structure with `documents/`
(inputs you provided), `notes/` (the agent's working notes), and `output/`
(deliverables), though an expert/task may add other files. A session's
workspace files, `notes/` included, belong to that session: other sessions
and jobs do not see them, and they are not in your cloud storage or the
project's knowledge.

Virtual workspaces keep their own files in SRW's storage between turns and
resumes. That storage is not your cloud storage, and a Virtual session has no
shell, git, or IDE: its workspace files show only through the session, when
the agent links one in chat or presents one on Canvas. A cloud folder attached
to a Virtual session is different: it is reached at `cloud/<name>` like on any
other tier (see Cloud storage below). Container and VM workspaces can be
git-versioned. None workspaces have no workspace files.

## Handing a file to the user

In a session, write a workspace-relative link to the file in chat, for example
`[index.html](output/site/index.html)`. Tapping it downloads the file, on a
phone too: any type, up to 50 MB; a Container or VM workspace must be running.
A file presented on the Canvas also has **Download** in the Canvas toolbar.
Never link an absolute path such as `/home/agent-host/workspace/...`. Don't
promise a **Files** button unless the session has a cloud folder (below).

## Git

The built-in git server hosts repositories for git-capable workspaces:

- **Workspace / Git buttons** (on job rows and in reviews; in a session, the
  **Git** entry of the chat header's **More actions** (⋮) menu) appear when
  that record actually has a repository and open its files, commits, phase
  tags, and branches.
- Standalone and project jobs can use different repository/branch layouts;
  delegated work may share a parent workspace. Use the links shown on the
  current record rather than assuming one repository per job.
- **Projects** carry repositories too: a managed jobs repo plus any source or
  reference repos you add on the Repos tab. Project membership grants
  matching git access automatically.

You sign into the git server with the same account as the app (single
sign-on).

## Cloud storage

Shared cloud file storage (WebDAV-based) connects agent work to files humans
can open. A cloud folder reaches an agent as a connector and appears in its
workspace at `cloud/<name>`. Only a file written there can reach the cloud
(directly at **Read-write**, after the user's review at **Protected**, never
at **Read-only**); a file written anywhere else in the workspace does not.

- **Projects** can have their own cloud folder: **Open Project Folder** on the
  project's Overview opens it. What agents may do in it is the folder's
  **Default access** (**Read-only**, **Protected**, or **Read-write**, as far
  as the cloud offers each), set on the project's **Connectors** tab under
  **Kept by SRW**; a session can choose another level when it is created.
- A **personal project** has no folder of its own. Its cloud is its owner's
  **My cloud** (connected once on the **Connectors** page; the project's
  **Connectors** tab says when it is not connected and links there), which only the
  owner's own sessions mount, by default once it is connected; adding a member
  to a personal project shares no files.
- **Sessions** can have a session folder in the cloud (the **Session outbox**
  connector). While one is attached, **Files** in the chat header's **More
  actions** (⋮) menu opens it, and an ended session keeps a **Files** button
  in the header. A session without a session folder has no **Files** entry;
  its workspace files reach you as links in chat (see Handing a file to the
  user above). With the outbox attached, the agent can also hand you a file
  by writing it into `cloud/outbox`.
- **Virtual** sessions reach attached cloud folders too, at the same
  `cloud/<name>` path, with the agent's file tools and no shell: there is no
  workspace Pod, and each file operation goes to the cloud directly. Listings
  and searches under `cloud/` are bounded and say when they stopped (a search
  considers at most 200 files), a search across the whole workspace is refused
  while folders are attached (name a folder instead), reads above 50 MiB are
  refused, and a write to a **Read-only** folder fails as a tool error.
- On Virtual today that covers **Nextcloud**: a project folder at
  **Read-only** or **Read-write**, **My cloud**, and the session outbox. A
  folder at **Protected**, or on a cloud that has no Virtual delivery yet (a
  cloud that signs in with a token, such as OpenCloud), needs a Container. A
  new session whose default connectors include such a folder starts on a
  Container when Containers are allowed; a session that stays Virtual lists
  the folder it left out and why.
- **Jobs** can **Export to Cloud** — copy deliverables into the shared
  folder — and some project-job reviews happen directly in a cloud folder.

Same single sign-on as the app.

Workspaces on a custom image (not one of SRW's) run unprivileged, so they have no cloud-folder
mount unless your operator sets the Helm value `workspace.customImages.privileged`.

A normal writable session mount is live. On deployments that enable it,
**Protected** is a project cloud folder's access level chosen when a session
is created: an eligible Nextcloud project folder is exposed through a private
staging layer, and the user applies or rejects the whole diff from the review
banner above the conversation (**Review changes**). It currently requires a
Container workspace; route setup, review, and failure questions to the focused
protected-cloud guide.

## The in-browser IDE

When a full workspace supports it, **IDE** buttons (jobs list, job review,
and the chat header's **More actions** (⋮) menu) open the agent's workspace in
a browser-based code editor—the
fastest way to inspect what an agent produced or make a quick edit. It starts
on demand, so give it a moment on first open. A finished job's IDE can be opened
again; for a few minutes after it was stopped, or after the job ended while it
was open, the old one is still being removed and **IDE** says so. Virtual and
None sessions do not provide this workspace IDE.

## Citations

When agents research, they cite. Sources are captured at cite time (with a
snapshot of what the page/document said), shown inline as numbered chips
(¹ ² ³, numbered per answer) that open the source, and collected in a
**Citations panel** (in sessions) or on the job's citation views. A quoted
passage is checked against the source at once and its support for the claim
in the background; each citation shows whether it is being checked, verified,
unverified (with the reason) or not checked, plus a **view original** link,
and for cloud documents an on-demand check for whether the source drifted
since it was cited. Nothing is deleted: a citation the agent stops using is
shown as withdrawn. A delivered Markdown document ends with footnotes for the
sources it cites. Bibliographies can be generated from the collected sources.

## Uploading files

- **Job creation** has a documents dropzone (pdf, doc/docx, txt, md, images,
  zip).
- **Chat** accepts attachments (documents, images, audio, video), including
  drag-and-drop, paste, and mobile camera capture.

## Connecting outside tools (MCP)

Under **Settings → MCP Tokens** you can mint tokens that let external AI
tools (like Claude Code) talk to this app — list jobs, read results, create
work — with copy-paste connection instructions. Scope tokens to yourself or
a project, and set an expiry. Of your sessions and notifications, a token
scoped to a project sees only those of that project. Personal access tokens
for the REST API are managed under **Settings → API Keys**.

## Publish or host something the agent builds

Treat “Can you put my website online?” as a request to help get it online.
Explain the resources needed before expecting the user to provide them. The
agent can prepare site files with workspace file tools; actually deploying
requires a destination, a supported way to reach it, and the user's authority
to publish there.

**Choose a destination.** For a simple business information site, a static
hosting service that publishes the site's finished files is often enough.
An app with a server, database, or accounts
needs hosting that supports those components. An existing hosting account may
already suffice. Ask about existing hosting and the site's needs, recommend
the simplest suitable option, and verify provider-specific features, prices,
and deployment steps from current provider documentation before recommending
a purchase. Do not require a custom domain just to begin: many hosts provide
an initial address. A domain is the site's chosen public name; it can be
connected later through the provider's documented DNS instructions.

**Arrange access.** Depending on the chosen provider, deployment may use a
repository connection, API/CLI, SSH/SFTP, or browser dashboard. These are
external routes to verify, not a claim that SRW has a named integration for
that provider. Use `datasources` for available connectors and credential
setup. For scripts or builds, read `permissions-and-availability` to enable
a Container workspace and Shell tools. For a dashboard, read
`canvas-and-browser` to enable Browser tools. When shared browser is available,
the user can take control to log in, release control, and tell the agent to
continue; do not ask for passwords in chat. If direct access cannot be
arranged, prepare the files and walk the user through the provider's upload
or deployment steps.

**Prepare and publish.** Build the site, explain the target and any costs or
remaining decisions, and make the result reviewable with the available file
or preview tools. Keep preparing while hosting access is pending. Obtain any
still-needed purchase or publication authorization, then deploy only through
an available, verified operation. Check the resulting public URL before
claiming it is online; otherwise state what was prepared and the next step.

SRW's workspace is a working environment. Canvas file views and deployment-
dependent Live Preview are session previews, not a documented permanent
public hosting service. A missing hosting integration does not prevent the
agent from helping prepare a deployment to an external host. The live
`workspaces.select` capability describes the workspace, not a hosting
provider's compatibility, account access, or deployment readiness.
