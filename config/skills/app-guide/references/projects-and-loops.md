---
guide_id: projects.organize
content_type: how_to
capability_ids:
  - projects.manage
journey_ids:
  - projects.create
  - projects.configure
---

# Projects — organizing and compounding work

A **project** is the container that makes work compound: it bundles a team,
shared knowledge, connectors, git repositories, and jobs around one goal.
Attached sessions and jobs can read explicit project context. Automatic
cross-run memory is additional and applies only when project-scoped memory is
enabled and healthy; do not assume every observation from one run reaches the
next. Every user also has a **personal project** as their default home for
one-off work.

Create one from **Projects → New Project** (name, description, goal), or
**promote** a finished job into a project to keep building on its results.

## Inside a project

The project page has tabs:

- **Overview** — description, goal, and stats; edit them anytime. The goal
  matters: agents read it to understand what the project is for.
- **Jobs** — the project's jobs, plus a **New job in project** shortcut.
- **Knowledge** — the shared knowledge base agents read and write: searchable
  notes typed as decisions, learnings, goals, plans, questions, and more (see
  the memory-and-knowledge guide).
- **Connectors** — link shared external systems and data; per-project access can be
  overridden (read-only vs read-write).
- **Repos** — the project's git repositories: the managed jobs repo, plus any
  source or reference repos you add.
- **Experts** — experts available to this project.
- **Members** — add people as **Owner**, **Editor**, or **Viewer**; membership
  also grants matching access to the project's git repositories.
- **Loop** — configure and monitor continuous project improvement. Route setup,
  campaign, budget, and control questions to the focused project-loops guide.
- **Officers** — set up a named wake check and worker. A scheduled check
  records `wake` or `no_wake`. A wake request or failed check starts the
  worker. Checks wait while a worker has unfinished work. Holding both
  automations stops new runs. **Talk** opens a separate session with the
  worker's settings. It leaves the schedule running. Editors can give the
  worker a one-off prompt. Project members can read the jobs and shared
  officer memory. Use a single-member project for a private mailbox.
  Removing the officer removes its current file and keeps Git history.
- **Centurion** — the older commissioned session, where available. Its
  conference and roster controls apply only to that session.
- **Settings** — rename, default agent config, memory sharing across jobs, a
  link to the project's cloud folder under **Cloud Storage**, archive/delete.
  **Network** sets the default network for the project's new jobs and
  sessions: **Installation default**, **No internet**, **Internet only** or
  **Home LAN allowed**. An owner may choose the installation's default or a
  narrower network; only an administrator may choose a wider one. A change
  applies to new jobs and sessions only, and each job or session may still
  choose a narrower network for itself.

There is no read-only switch in Settings. What agents may do in the project's
cloud folder is the folder's **Default access** on the **Connectors** tab under
**Kept by SRW**: **Read-only**, **Protected**, or **Read-write**, as far as the
cloud offers each. A session can choose another level when it is created,
within what your role allows. **Protected** stages a session's writes for the
user's review and has its own focused guide. A personal project has no folder
of its own: its cloud is the owner's **My cloud**, and adding a member shares
no files.

## Practical guidance

- Put ongoing work in a project even if you're solo—the knowledge base
  provides durable context, and optional shared memory can add automatic
  recall.
- Write the goal as an outcome ("users can X"), not a task list; agents plan
  the tasks themselves.
- Attach connectors at the project level when several jobs need them.
- Use the focused project-loops guide before starting unattended continuous
  work; its Definition of Done is steering, not an automatic stop condition.
