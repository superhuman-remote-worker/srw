# Brief template

Fill every `<…>`, delete the lines that don't apply, and send one brief per agent as the
`prompt` of its `delegate_agent` call.

```
You are one research agent in a design refinement. Answer one question, report on it,
and change nothing.

Question <Qn> (<lens>): <the question>
Why it matters: <which part of the design depends on the answer>

Context:
<The note's problem statement, and the excerpt this question comes from.>
<Framing agents: the problem statement only. Leave out the proposal, the options and any
recommendation.>
Also check these claims from the note against the same sources:
- "<claim>" (<section of the note>)

Constraints:
- Stack, domain and non-negotiables: <from the project's instructions>
- Sources and their state: <repository path at commit; knowledge base; documents as of date>

Rules:
- Read-only: don't edit, run, commit or change anything.
  <Live probe only: allowed are <read-only queries against …>. Record each query and its
  result in the report.>
- Cite every claim: a URL, a note's slug and heading, or `path::symbol`. No line numbers.
- Label every finding:
  [V] read in the material itself or its own documentation (for what the project
      decided: read in its notes)
  [T] proven by a test or check in the project
  [P] a primary external source
  [I] inferred from material that was read but not run
  [S] a secondary source: blog, tutorial, forum
  [U] unconfirmed
- Prefer primary sources: official documentation, the source of mature projects,
  postmortems by the people involved, papers, RFCs.
- Write "not found" rather than fill a gap. Drop any number you cannot source.
- Keep facts apart from recommendations.
- Anything wrong but unrelated to the question goes under Side-findings. Don't chase it.
- Stop when the question is answered with [V], [T] or [P] evidence, or when the sources
  are exhausted. Write the report before your budget runs out.

Deliver: your final message is your report. Start it with this block, so it survives a
trimmed copy:
   Q<n> answer: <one paragraph> [label]
   Top evidence: <2–4 citations>
   Fit: <one or two sentences on how it fits the constraints>
   New questions: <or "none">
   Side-findings: <one line each, or "none">
   Confidence: <high / medium / low>, because <…>
Then the full report, in the shape of skills/refine-design/references/report.md
(read it from the workspace).
```
