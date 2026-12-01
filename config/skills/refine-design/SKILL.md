---
name: refine-design
description: Use when a feature, issue or design note already exists and the user asks to refine it until it is ready to implement — flesh it out, make it implementation-ready, or run subagents over the material and the web before building. Writes a question list, delegates 4–15 read-only research subagents over the material, the project's notes and the web, verifies what the design rests on, and rewrites the note with answers, corrections and the decisions left for the owner. Needs delegate_agent. Not for implementing, for small edits or rewording, for a note's first draft, or for a question one search answers. For weighing a single decision use brainstorming; for researching one question yourself use research-guide.
display_name: Refine Design
icon: fact_check
color: "#94e2d5"
tags:
  - planning
  - research
  - design
  - delegation
---

# Refine Design

Refine the note the user named. If they named none, use the note under discussion in
this conversation. If there is none, ask which note and stop.

This skill needs `delegate_agent`. If it is not among your tools, delegation is off for
this session: tell the user it can be turned on under **Agent Settings → Tools →
Delegation** (an administrator may have turned it off), and stop. Don't do the research
yourself instead: one context cannot hold what the agents read.

## What the run must produce

The note, rewritten so that someone can implement it without re-deriving the design and
without deciding a hard question in haste. At exit:

- Every open question the draft raised, stated or implied, is answered with cited evidence
  or turned into a decision row with options and a recommendation.
- The change lands on a named seam of the existing material: the code, documents or
  process it changes. What is reused and what is new are named. A redundant
  reimplementation of something that already exists has been ruled out by reading, not
  by memory.
- The chosen approach names at least one rejected alternative and why it lost.
- Claims carry evidence labels, numbers carry sources, and corrections to the previous
  version are listed.

The run does not implement, does not edit the material, and does not decide product,
cost or irreversible questions for the owner. Thoroughness matters more than cost or
length: a longer note that answers everything is the point. That is no reason to run the
agents on the most expensive model (Rules → Agent model).

## 1. Intake

1. Read the note, every note it links to, and the project's instructions: its charter
   note, and `CLAUDE.md` or `AGENTS.md` when the material is a repository. Learn where
   notes and research live, the stack or domain, and the non-negotiables.
2. Record the "before" version: the note's commit or knowledge-base version. If the note
   lives in a repository and has uncommitted changes, commit them by path first, so the
   rewrite can be compared with them.
3. Record the state of each source the agents will read: a repository's commit, a
   document set's date.
4. Pick a tier and say why in one line:

   | Tier | Scope | First wave | Second round |
   |---|---|---|---|
   | S | A bounded fix or feature inside one component, on a known seam | 4–5 agents | ≤ 2 |
   | M | Crosses two components, or touches a contract: API, schema, config, prompt, template | 6–9 | ≤ 3 |
   | L | Architecture, a new subsystem, a lifecycle change, or anything with a rollout | 10–15 | ≤ 5 |

5. Skip when the note already passes the exit checklist, when the change is trivial, or
   when the note has no open question. Say so and stop.

## 2. Questions first

Before launching any agent, write the question list. It decides the quality of the run.

- the open questions the note states;
- the assumptions it makes without stating them: a mechanism it presumes exists, a
  behaviour it presumes, a limit it presumes holds;
- the decisions it implies but does not name;
- its claims about the past: "we rejected X", "Y was built for this", "Z has no callers".

Number them Q1, Q2, … and give each a lens (§3). Each question gets its own agent, except:

- At tier S, two questions may share an agent. At tier M, only when they read the same
  sources. At tier L, never.
- Claims about the past are not questions of their own. Fold each into the brief of the
  question that reads the same sources. Only claims that fit nowhere go to one shared
  claims-check agent (Trail lens).
- A question that no lens fits is usually a decision for the owner. It goes straight to
  the decisions, without an agent.

Write the list into the conversation, then launch without waiting.

## 3. Lenses

A lens is the kind of evidence an agent is sent for.

| Lens | Question it answers | Where it looks | Agents |
|---|---|---|---|
| **Seams** | What exists, which layer the change lands on, which conventions apply, what gets reused, which tests or checks exist, what would be redundant | The material, read-only: a repository, documents, the knowledge base | 1 per seam the change lands on, at most 3 |
| **Trail** | What was decided or rejected before and why; which open issues touch this | The project's notes, archive and backlog (`kb_search`, `kb_grep`, `kb_related`); a repository's history searched by message | S 0 · M 1 · L 1 |
| **Reference** | Given the proposed mechanism, how it is done well: the canonical implementation, known pitfalls, the numbers that bound it | Web, primary sources only | 1 per mechanism |
| **Framing** | Given only the problem, how others solved this class of problem; the alternatives, including the simplest one and doing nothing; when each would be the better choice | Web, and any comparable systems the owner named | S 1 · M 1 · L 2 |
| **Adversary** | Why the current proposal fails: failure modes, hidden costs, second-order effects, what an experienced reviewer would reject | The note, the material, the web | 1 at every tier |
| **Verification** | How the result is proven: tests, live check, gate, rollout and rollback | The tests and checks, past gate records | L 1 |
| **Live probe** (optional) | Turns an [I] answer into [V] by observing the running system | Read-only queries, only when the roster offers a type that can run them | When an [I] answer could be settled cheaply |

Rules the lenses carry:

- Framing agents get the problem statement only: no proposal, no options, no
  recommendation. Everything else they may have.
- Seams and Trail read the sources as they are, at the recorded state, and cite
  symbols or headings, not line numbers.
- A live probe never writes to a shared environment. When in doubt, skip it and leave
  the answer [I].

## 4. Briefs

Every agent gets the brief in `skills/refine-design/references/brief.md`, filled in. The
brief names `skills/refine-design/references/report.md`, the shape of the report, which
the agent reads from the shared workspace.

Each agent's final message is its report. SRW keeps the full text at
`.subagents/<handle>/report.md` and hands you a trimmed copy. If the project's
instructions name a place for research (in a knowledge vault that is usually
`knowledge/research/<topic>/reports/`), save each report there after the wave. Otherwise
the reports stay in the workspace, and the refinement record lists their paths.

## 5. Fan out

Launch the whole first wave in one message, so it runs concurrently. The mechanics are in
"Fan out here" at the end. Wait until every agent has finished before synthesising.

## 6. Synthesis

Do this yourself; never delegate it. The conflicts between reports are where the value
is, and only the agent that holds the whole picture, including the conversation that led
to the note, can see them.

1. The read-only research type has no write tools. If any agent ran on a type that can
   write, check the material for changes (`git_status` on a repository) and stop and tell
   the user if anything changed.
2. Read every report in full from `.subagents/<handle>/report.md`, one lens at a time,
   not only the trimmed copies.
3. Build the question table: Q → answer → evidence → status (*answered*, *decision*, or
   *unresolved*).
4. Name the conflicts between reports and resolve them by evidence rank. A conflict the
   rank cannot settle becomes a decision row or a second-round question.
5. Before a claim that a decision or work package rests on goes into the note, verify it
   yourself: open the file, open the source. Never relay it on an agent's word.
6. Drop every number that has no source.
7. Record side-findings as unverified, with the report that raised them. Don't fix them.

## 7. Second round

At most one, within the tier's cap, aimed only at questions the first wave raised or
left unresolved. If a third would be needed, the question list was wrong: stop and say
so.

## 8. Rewrite

Rewrite the note; don't append to it. Keep its facts (reproductions, measurements,
counts) unless the research corrected them. A knowledge-base note is rewritten with
`kb_update`, a file with your edit tools. The result must pass
`skills/refine-design/references/exit_checklist.md`: a small issue note covers each item
in a few lines, an architecture note covers them in full. End with the refinement record
described there.

Then:

- If a backlog or index note points at the note, update it when its title, priority or
  summary no longer matches the rewritten note.
- If the note lives in a repository, commit the note, the reports and any backlog change
  by path, as one commit, unless the project's instructions say otherwise. Never push.

## 9. Handback

Reply with:

- what changed in the note, the most important correction first;
- the decisions for the owner, each with its recommendation;
- the side-findings, one line each, with an offer to file them as backlog notes;
- where the note and the reports are, and any checklist item that is still not met, with
  the reason.

Don't restate the note.

## Rules

### Read-only

No agent edits the material, the notes or the configuration, or changes an environment.
You edit the note and, if needed, its backlog entry, and save the reports.

### Evidence

| Label | Meaning | Rank |
|---|---|---|
| [V] | Read in the material itself: the code, or the tool's or vendor's own documentation. For what the project decided or recorded: read in its notes. A note's claim about how the system behaves is not [V] until it is read in the material. | 1 |
| [T] | Proven by a test or check that runs in the project | 1 |
| [P] | A primary external source: official documentation, the source of the project cited, a paper, an RFC, a postmortem by the people involved | 2 |
| [I] | Inferred from material that was read but not run | 3 |
| [S] | A secondary external source: a blog, a tutorial, a forum answer | 4 |
| [U] | Unconfirmed: stated without a source | 5 |

- A load-bearing claim, one that a decision or work package rests on, enters the note only
  at rank 1 or 2.
- Failure modes may be [I]; label them. A decision or work package may not rest on an [I]
  alone.
- Two [S] sources that agree do not make a [P].
- A number without a source does not appear.

### Anchoring

The draft's proposal is a hypothesis, not the frame. Framing agents never see it, and the
Adversary argues against it. For the chosen approach, the note names the closest
alternative and why it lost. If no alternative was found, the note says so.

### Deciding versus escalating

Decide a question yourself when the evidence is rank 1 or 2 and the choice is technical,
reversible, or cheap to change. Escalate it when it is a product question, a cost
question, irreversible (a schema, a public contract, a deployment default), or when the
evidence is split. An escalation is a decision row: the options, a recommendation, the
reason, and what evidence would settle it. A run that returns more decision rows than
answered questions has failed; say so in the handback.

### Agent model

Research agents belong on an upper-mid model tier: never above it, never below it.

| Tier | Models |
|---|---|
| T1 | Haiku, Luna, 8B-class models |
| T2 | Sonnet, Terra, Gemini Argon, DeepSeek Flash, Kimi K3.1 Pro |
| T3 | Opus, Sol, Gemini Carbon |
| T4 | Fable, Astra |

- Reading the material and the web is well within T3, and a wave of 10–15 agents on T4
  costs several times as much for the same reports.
- Don't drop to T2 or T1 to save money. Design is where a weak answer costs more than the
  tokens it saved.
- The synthesis (§6) and the rewrite (§8) stay with you, on your own model.

The roster entry sets a child's model, not you; unless the expert pins one, it is your
own. If you run on a T4 model, say in the question list that the wave will run on it, so
the user can pin a T3 research model for the expert before the next run.

## Fan out here (SRW)

- One `delegate_agent` call per agent, all first-wave calls in a single message, in the
  foreground: leave `run_in_background` unset, so the reports come back together as the
  calls' results. Calls above the session's concurrency limit queue; they don't fail.
  Some model families make one tool call per message; then the agents run one after
  another. Send them back to back and synthesise only after the last one.
- `subagent_type`: the roster's read-only research type, `explorer` (workspace, web,
  paper, knowledge-base and git read tools, no write tools). If the roster has no
  `explorer`, use `reader`. Never send a research brief to a type that can write.
- `description`: the question and its lens, e.g. `Q3 Reference: retry backoff`.
- `prompt`: the filled brief. The child sees nothing of this conversation. Leave `fork`
  false: it would hand the child your whole conversation, proposal included.
- A child has no token budget by default and stops on its own; the roster can set a turn
  or token cap. A child that hits one returns a partial report; treat its gaps as
  unresolved, not as "not found".
- Each result starts with a header line giving the child's turns and tokens. Record them
  for the refinement record; your own tokens are not visible to you.
