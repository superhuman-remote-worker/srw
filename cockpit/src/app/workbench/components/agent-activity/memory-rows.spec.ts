import {describe, expect, it} from 'vitest';
import {
  describeMemoryGroup,
  describeMemoryRow,
  formatCount,
  formatMs,
  groupMemoryRuns,
} from './memory-rows';
import {AuditEntry} from '../../../core/models/audit.model';

/** A lean audit row as the list read sends it: the row's own fields, with its payload spread over them. */
function row(id: number, stepType: string, payload: Record<string, unknown> = {}): AuditEntry {
  return {
    _id: String(id),
    id,
    job_id: 'job-1',
    step_number: id,
    step_type: stepType,
    node_name: 'recall_store',
    timestamp: '2026-11-27T10:00:00Z',
    iteration: 0,
    ...payload,
  } as AuditEntry;
}

// Payloads as the k3d audit store holds them (2026-11-27).
const RETRIEVE = {count: 50, total_tokens: 11033};
const INJECT = {
  count: 10,
  total_tokens: 2732,
  present: 0,
  appended: 5,
  stats: {
    blocks: 1,
    errors: [],
    latency_ms: 3404.64,
    per_retriever: {kb_notes: 0, recall_hybrid: 17},
    injected_total: 10,
    tokens_injected: 2732,
    candidates_total: 17,
  },
  retrieval: {seq: 1, mode: 'async', age_ms: 370.1, degraded: null, started_this_request: true},
};
const VERDICT = {
  action: 'MERGE',
  new_id: 'e10d15b3-5668-465d-9c1b-892aac7c1fbc',
  reason: 'The candidate supplies procedural steps that complement the existing requirement.',
  retired: ['144c0e52-a8b6-4f32-896f-aec6ab80db76', '279446ef-630d-486b-af2c-b0cb23225894'],
};
const STORE = {
  // The audit read keeps the row's id and sends the stored memory's as `memory_id`.
  memory_id: '0967a41f-74d4-4f5e-b5c3-67ffec9abf24',
  type: 'factual',
  source: 'observer',
  tokens: 66,
  importance: 0.9,
};
const DEDUP = {source: 'compaction', similarity: 0.968, existing_id: '213d08e1-ff57-46ac-9ac9-4c46a0321cf1'};
const PREFETCH = {
  turn: 1,
  errors: ["retriever:recall_hybrid: NotFoundError: Error code: 404 - Model 'qwen3-embedding-8b-local' not found"],
  reason: null,
  status: 'empty',
  budget_s: 3.0,
  memories: 0,
  knowledge: 0,
  duration_ms: 56.8,
};
const KNOWLEDGE = {count: 5, counts_by_binding: {project: 5}};

const value = (view: ReturnType<typeof describeMemoryRow>, label: string) =>
  view!.details.filter((d) => d.label === label).map((d) => d.value);

describe('describeMemoryRow', () => {
  it('is null for a row that is not a memory row', () => {
    expect(describeMemoryRow(row(1, 'llm'))).toBeNull();
    expect(describeMemoryRow(row(1, 'tool'))).toBeNull();
  });

  it('retrieve: how many memories and tokens', () => {
    const view = describeMemoryRow(row(1, 'memory_retrieve', RETRIEVE))!;
    expect(view.op).toBe('retrieve');
    expect(view.summary).toBe('50 memories · 11.0k tokens');
    expect(value(view, 'Tokens')).toEqual(['11033']);
    expect(view.failed).toBe(false);
  });

  it('inject: the counts per retriever and the latency', () => {
    // The latency is what showed that injection held every model call back.
    const view = describeMemoryRow(row(1, 'memory_inject', INJECT))!;
    expect(view.op).toBe('inject');
    expect(view.summary).toBe('10 injected · 2.7k tokens · kb_notes 0, recall_hybrid 17 · 3.4 s');
    expect(value(view, 'Latency')).toEqual(['3.4 s']);
    expect(value(view, 'Per retriever')).toEqual(['kb_notes 0, recall_hybrid 17']);
    expect(value(view, 'Candidates')).toEqual(['17']);
    expect(value(view, 'Appended')).toEqual(['5']);
    expect(value(view, 'Already present')).toEqual(['0']);
    expect(value(view, 'Retrieval')).toEqual(['async, 370 ms old']);
    expect(view.failed).toBe(false);
  });

  it('inject: an older row has the count and the tokens only', () => {
    const view = describeMemoryRow(row(1, 'memory_inject', {count: 3, total_tokens: 420}))!;
    expect(view.summary).toBe('3 injected · 420 tokens');
    expect(view.details.map((d) => d.label)).toEqual(['Injected', 'Tokens']);
  });

  it('inject: errors and a degraded retrieval are shown as failures', () => {
    const view = describeMemoryRow(
      row(1, 'memory_inject', {
        ...INJECT,
        stats: {...INJECT.stats, errors: ['scorer:reranker: 429 Too Many Requests']},
        retrieval: {...INJECT.retrieval, degraded: 'timeout'},
      }),
    )!;
    expect(view.failed).toBe(true);
    expect(view.summary).toContain('1 error');
    expect(view.details.filter((d) => d.error).map((d) => [d.label, d.value])).toEqual([
      ['Degraded', 'timeout'],
      ['Error', 'scorer:reranker: 429 Too Many Requests'],
    ]);
  });

  it('verdict: the action and the reason, the ids as ids', () => {
    const view = describeMemoryRow(row(1, 'memory_verdict', VERDICT))!;
    expect(view.op).toBe('verdict');
    expect(view.summary).toBe(`MERGE · ${VERDICT.reason}`);
    expect(value(view, 'Reason')).toEqual([VERDICT.reason]);
    expect(view.details.filter((d) => d.id).map((d) => [d.label, d.value])).toEqual([
      ['New memory', VERDICT.new_id],
      ['Retired', VERDICT.retired[0]],
      ['Retired', VERDICT.retired[1]],
    ]);
  });

  it('verdict without a new memory or retired ones lists neither', () => {
    const view = describeMemoryRow(
      row(1, 'memory_verdict', {action: 'ADD', new_id: null, reason: 'new fact', retired: []}),
    )!;
    expect(view.details.map((d) => d.label)).toEqual(['Action', 'Reason']);
  });

  it('store: the type, the tokens and the importance', () => {
    const view = describeMemoryRow(row(1, 'memory_store', STORE))!;
    expect(view.op).toBe('store');
    expect(view.summary).toBe('factual · 66 tokens · importance 0.9 · from observer');
    expect(view.details.find((d) => d.label === 'Memory')).toEqual({
      label: 'Memory',
      value: STORE.memory_id,
      id: true,
    });
  });

  it('dedup: the similarity', () => {
    const view = describeMemoryRow(row(1, 'memory_dedup', DEDUP))!;
    expect(view.op).toBe('dedup');
    expect(view.summary).toBe('duplicate, not stored · similarity 0.968 · from compaction');
    expect(view.details.find((d) => d.id)?.value).toBe(DEDUP.existing_id);
  });

  it('prefetch: the status, what it found, how long it took, and its errors', () => {
    const view = describeMemoryRow(row(1, 'memory_prefetch', PREFETCH))!;
    expect(view.op).toBe('prefetch');
    expect(view.summary).toBe('empty · 0 memories · 0 notes · 57 ms · 1 error');
    expect(view.failed).toBe(true);
    expect(value(view, 'Error')).toEqual(PREFETCH.errors);
    const timedOut = describeMemoryRow(
      row(2, 'memory_prefetch', {...PREFETCH, errors: [], status: 'timeout', reason: 'budget'}),
    )!;
    expect(timedOut.summary).toBe('timeout (budget) · 0 memories · 0 notes · 57 ms');
    expect(timedOut.failed).toBe(false);
  });

  it('knowledge: the notes per binding', () => {
    const view = describeMemoryRow(row(1, 'knowledge_inject', KNOWLEDGE))!;
    expect(view.op).toBe('knowledge');
    expect(view.summary).toBe('5 notes · project 5');
  });

  it('unavailable: the component and its error', () => {
    const view = describeMemoryRow(
      row(1, 'memory_unavailable', {component: 'memory', error: 'no embedding key', error_type: 'ValueError'}),
    )!;
    expect(view.summary).toBe('memory: no embedding key');
    expect(view.failed).toBe(true);
  });

  it('a memory step it does not know shows its plain fields', () => {
    const view = describeMemoryRow(row(1, 'memory_rerank', {kept: 4, model: 'r', nested: {a: 1}}))!;
    expect(view.op).toBe('rerank');
    expect(view.summary).toBe('kept 4 · model r');
  });

  it('never shows a row field as payload', () => {
    const view = describeMemoryRow(row(1, 'memory_rerank', {}))!;
    expect(view.details).toEqual([]);
    expect(view.summary).toBe('');
  });
});

describe('formatting', () => {
  it('shortens token counts from a thousand on', () => {
    expect(formatCount(950)).toBe('950');
    expect(formatCount(11033)).toBe('11.0k');
  });

  it('gives short times in milliseconds and long ones in seconds', () => {
    expect(formatMs(56.8)).toBe('57 ms');
    expect(formatMs(3404.64)).toBe('3.4 s');
  });
});

describe('groupMemoryRuns', () => {
  const keys = (rows: AuditEntry[], fold = true) =>
    groupMemoryRuns(rows, fold).map((item) =>
      item.kind === 'row' ? item.key : `${item.key}[${item.rows.map((r) => r._id).join(',')}]`,
    );

  it('folds a run of consecutive memory rows into one group', () => {
    const rows = [
      row(1, 'llm'),
      row(2, 'memory_retrieve'),
      row(3, 'memory_inject'),
      row(4, 'knowledge_inject'),
      row(5, 'tool'),
      row(6, 'memory_store'),
      row(7, 'llm'),
    ];
    // A single memory row between other rows stands alone.
    expect(keys(rows)).toEqual(['1', 'memory:2[2,3,4]', '5', '6', '7']);
  });

  it('keeps the group key while the run grows at the live end', () => {
    // Oldest first: the tail appends. Newest first: it prepends.
    const before = [row(1, 'llm'), row(2, 'memory_retrieve'), row(3, 'memory_inject')];
    const after = [...before, row(4, 'memory_verdict'), row(5, 'memory_store')];
    expect(keys(before)).toEqual(['1', 'memory:2[2,3]']);
    expect(keys(after)).toEqual(['1', 'memory:2[2,3,4,5]']);
    expect(keys([...after].reverse())).toEqual(['memory:2[5,4,3,2]', '1']);
  });

  it('a run that ends when another row arrives is closed, and the next one is a new group', () => {
    const rows = [row(2, 'memory_retrieve'), row(3, 'memory_inject'), row(4, 'llm'), row(5, 'memory_store'), row(6, 'memory_verdict')];
    expect(keys(rows)).toEqual(['memory:2[2,3]', '4', 'memory:5[5,6]']);
  });

  it('folds nothing when asked not to (the reader looks at memory rows only)', () => {
    const rows = [row(2, 'memory_retrieve'), row(3, 'memory_inject')];
    expect(keys(rows, false)).toEqual(['2', '3']);
  });

  it('is empty for no rows', () => {
    expect(groupMemoryRuns([])).toEqual([]);
  });
});

describe('describeMemoryGroup', () => {
  it('counts what the run did, in the order it is listed, and its failures', () => {
    const group = describeMemoryGroup([
      row(11, 'memory_retrieve', RETRIEVE),
      row(12, 'memory_inject', INJECT),
      row(13, 'memory_retrieve', RETRIEVE),
      row(14, 'memory_prefetch', PREFETCH),
      row(15, 'knowledge_inject', KNOWLEDGE),
    ]);
    expect(group.summary).toBe('2 retrieve · 1 inject · 1 prefetch · 1 knowledge');
    expect(group.failed).toBe(1);
    expect([group.firstStep, group.lastStep]).toEqual([11, 15]);
  });

  it('gives the step range whichever way the rows are listed', () => {
    const group = describeMemoryGroup([row(15, 'memory_store', STORE), row(14, 'memory_verdict', VERDICT)]);
    expect([group.firstStep, group.lastStep]).toEqual([14, 15]);
  });
});
