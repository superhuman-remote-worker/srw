# Exit checklist: "ready to implement"

A note that fails an item is not ready. The handback names the item and why.

1. **Goal and non-goals**, in one paragraph.
2. **Every question answered** at rank 1 or 2, or turned into a decision row. A question
   table: Q → answer → evidence → status.
3. **The seam:** the files, symbols, documents or process steps the change lands on, what
   gets reused, what is new.
4. **At least one rejected alternative** and why it lost, or "none found", stated.
5. **Failure modes** and how each is handled.
6. **Work packages** in order, each with a gate: the test or check that proves it.
7. **A verification plan:** which tests, which live check, rollout and rollback.
8. **Out of scope** and follow-ups.
9. **Corrections** to the previous version.
10. **Sources:** the reports, the material's references, the external sources.
11. **Decisions for the owner**, each with a recommendation.

## Formats

**Decision row:**

| # | Decision | Options | Recommendation | Why | What would settle it |
|---|---|---|---|---|---|

**Correction:** `N. "<what the previous version said>" (<section>): <what is true instead>. <label and source>.`

**Conflicts between reports**, when there were any: one bullet each, naming the conflict,
which report said what, and how it was resolved, with the evidence.

**Side-findings:** one bullet each, naming the report that raised it, marked unverified.

## Refinement record

At the end of the note:

```markdown
**Refinement record (<YYYY-MM-DD>).**
- **Tier:** <S/M/L>, because <…>.
- **Agents:** <n> in <one wave / two rounds>: <lens counts>.
- **Tokens:** <child tokens from the result headers>. **Wall-clock:** <start–end>.
- **Corrections:** <n>. **Decisions:** <n>. **Side-findings:** <n>.
- **Checklist:** passed after the first synthesis / needed the second round.
- **Reports:** <where they are kept>.
```

If the project keeps a log of refinement runs, add a row there too.
