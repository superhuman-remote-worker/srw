---
guide_id: memory-and-knowledge.understand
content_type: explanation
capability_ids:
  - memory.recall
  - projects.knowledge
journey_ids:
  - memory.configure-scope
  - projects.knowledge.browse
  - projects.knowledge.record
---

# Memory and knowledge — what persists

SRW has these related but different mechanisms:

1. **Conversation context** is the messages currently available to one running
   job or session.
2. **A memory** is who an agent is and what it wrote down for its next run. A
   project has as many as people make.
3. **Your own notes** are what your sessions know about you, in every project.
4. A project's **native knowledge base** is deliberate, typed, browsable
   project documentation, for everyone.
5. **Automatic memory** pulls single facts out of conversations and brings
   them back later. It is deprecated and off by default, for sessions and jobs.

Do not treat any one of these as a guaranteed substitute for the others.

## Context compaction is not long-term memory

As a conversation grows, SRW can compact older messages into a summary so the
agent stays within its model context window. In a session, `/compact` requests
that condensation. What has to last belongs in a knowledge note.

Compaction therefore preserves a working summary for this conversation; it is
not by itself a promise that a fact will be recalled by a future job or
session.

## Memories — who an agent is

An expert says how somebody works, a memory says who it is. Pick a memory when
you start a session, a job or an automation, and it goes on as that one: it
reads what was written down before and adds to it. With nothing picked, the
default, it is nobody in particular and leaves no memory behind. An officer has
one memory for its wake check and its worker.

- Pick it in the list of connectors, under **Memory**. **New…** makes one.
- It stays the same for the whole session or job. To work with another one,
  start another session.
- Everyone in the project can read it. Viewers read only; editors and owners,
  and the sessions they start, also write.
- **Projects → choose a project → Memories** shows, edits, renames, copies and
  deletes them, with their history. A memory that an officer or an automation
  has cannot be deleted.
- An agent cannot hand a memory on: a job that a session or an officer starts
  has none. It can plan a later run of itself with its own memory
  (`schedule_job` with `as_me`), never one as somebody else.

**Your own notes** are different: they are about you, go along into your own
sessions in every project, and nobody else sees them. Jobs never get them. They
are under **Settings → Memory**.

## Automatic memory — deprecated, off by default

Automatic memory is off for sessions and jobs, and it is going away. Do not
suggest turning it on; suggest a memory or a knowledge note instead. With it off, nothing
is extracted from conversations and nothing is recalled from it. Sessions and
jobs still read and write the project's knowledge base.

An expert's or a job's **Agent Settings** can still turn it on. SRW then
extracts facts from work and retrieves relevant ones later, when its database,
embedding, reranking, and extraction dependencies are available. A run
configured to require memory may pause or fail loudly instead of continuing
without it. Its scope follows the effective configuration:

- With **Share memories across jobs** / `project_scoped` enabled and a project
  attached, retrieval uses that project. A session has one project or none.
- With project sharing disabled, or without a project scope, memory stays with
  the current job or session thread.

The project setting is under **Projects → choose a project → Settings**. A
project job can also expose a project-memory override in **Agent Settings**.
Automatic memory has no general Cockpit browsing/editor surface, and no guide should
promise that a later run will recall a particular sentence.

## Native project knowledge — explicit, browsable notes

The native knowledge base is project-scoped. Agents whose actual tool list
includes the **Knowledge** tools can write, update, read, list, search, and
relate typed notes such as goals, plans, decisions, learnings, code insights,
sources, questions, state, and retrospectives. Project loops use these notes as
a coordination surface, but only work that actually writes notes appears
there.

A session starts with the list of the notes in its attached knowledge bases,
one line per note, and opens the ones that matter for the request. When notes
change later, also through another session, it is told which. On each turn it
also gets up to five notes that match the user's message, without
asking for them. When a session can write notes, it writes down lasting things
the user mentions (a decision, a new date, a correction, a contact) without
being asked, changes the note that is already there, and says so. This needs
no approval in any permission mode; a note it retires is archived.
An expert turns the list and these writing rules off with
`knowledge_injection.index: false`.

Jobs get neither the list nor matching notes: a job reaches the knowledge base only through its
Knowledge tools, unless its config override sets
`knowledge_injection.enabled: true`, or its project has **Feed
knowledge-base notes to jobs** turned on (Project → Settings, under Memory).
That project setting covers the project's jobs only. This feed is separate
from memory and does not follow the memory setting.

Open **Projects → choose a project → Knowledge** to:

- see summary counts, search, and page through notes;
- filter the list by the displayed note types and by **Active**, **Resolved**,
  **Superseded**, or **Archived**;
- open content, tags, confidence, phase, and relationships;
- change a note's status or delete it; and
- **Export** the knowledge base.

The current Knowledge tab does not provide a free-form create/content editor.
To record a new durable note conversationally, ask a session attached to the
project to write it and verify that the session actually has Knowledge tools.
Notes can be resolved, superseded, or archived, but convergence still depends
on agents and users maintaining them.

## Native knowledge is not an external OKF connector

An **OKF Knowledge Base** connector indexes Markdown/OKF notes from an external
Git repository. It is an additional, reusable, read-only library for agents in
this release; its repository remains the source of truth. Linking or selecting
one does not merge it into the writable native project knowledge base —
though a connector can be *attached* as a project's knowledge base, which
converts it into that project's writable vault. Route connection, readiness,
attachment, and reindexing questions to the focused **external OKF Knowledge
Base** guide.

## Where to put something important

| Need | Best current surface |
|---|---|
| Keep steering this conversation | Say it in the session; compact when needed, understanding that compaction is a summary |
| Preserve a reviewed project fact or decision | Ask an attached, Knowledge-enabled session to write a native knowledge note, then verify it on the project Knowledge tab |
| Have the same agent go on where it left off | Start it with a memory, and ask it to write down what the next run needs |
| Keep the project's durable purpose visible | Put the outcome in the project goal/description |
| Search an existing external notes repository | Connect/select an OKF Knowledge Base and use its focused guide |
