import { AuditEntry } from '../../../core/models/audit.model';
import { isMemoryStep } from '../../../core/services/audit-kinds';

/**
 * What a memory row says.
 *
 * The agent writes one audit row for each thing memory and the knowledge
 * base do around a model call: what was retrieved, what was injected into
 * the request and how long that took, what the observer decided about a new
 * memory, what was stored, what was a duplicate. The data is in the row's
 * payload, which the list read already carries (the lean list drops only
 * tool arguments, tracebacks and state). Agent Activity used to show none of
 * it: an expanded memory row said "Iteration: 0".
 *
 * These functions turn a row into one line for the list and into labelled
 * lines for the expanded row, and fold a run of consecutive memory rows into
 * one group. They read payloads defensively: older agents wrote fewer
 * fields.
 */

/** One labelled line of an expanded memory row. */
export interface MemoryDetail {
  label: string;
  value: string;
  /** The value is an identifier: shown through `<app-id>`. */
  id?: boolean;
  /** The value reports a failure. */
  error?: boolean;
}

export interface MemoryRowView {
  /** What memory did, one word: retrieve, inject, verdict, store, dedup, prefetch, knowledge, unavailable. */
  op: string;
  /** The row's data in one line. */
  summary: string;
  /** The row reports a failure or a degraded result. */
  failed: boolean;
  details: MemoryDetail[];
}

type Payload = Record<string, unknown>;

function num(value: unknown): number | null {
  return typeof value === 'number' && Number.isFinite(value) ? value : null;
}

function text(value: unknown): string | null {
  return typeof value === 'string' && value !== '' ? value : null;
}

function record(value: unknown): Payload | null {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
    ? (value as Payload)
    : null;
}

function list(value: unknown): unknown[] {
  return Array.isArray(value) ? value : [];
}

/** 950 -> "950", 11033 -> "11.0k". */
export function formatCount(value: number): string {
  return value < 1000 ? String(value) : `${(value / 1000).toFixed(1)}k`;
}

/** 57 -> "57 ms", 3404.64 -> "3.4 s". */
export function formatMs(value: number): string {
  return value < 1000 ? `${Math.round(value)} ms` : `${(value / 1000).toFixed(1)} s`;
}

function plural(count: number, one: string, many: string): string {
  return `${count} ${count === 1 ? one : many}`;
}

/** "recall_hybrid 17, kb_notes 5" from `{recall_hybrid: 17, kb_notes: 5}`. */
function counts(value: unknown): string | null {
  const entries = Object.entries(record(value) ?? {}).filter(([, n]) => num(n) !== null);
  return entries.length > 0 ? entries.map(([name, n]) => `${name} ${n}`).join(', ') : null;
}

class Lines {
  readonly details: MemoryDetail[] = [];
  add(label: string, value: string | number | null | undefined, flags: Partial<MemoryDetail> = {}): void {
    if (value === null || value === undefined || value === '') return;
    this.details.push({ label, value: String(value), ...flags });
  }
}

function retrieve(p: Payload): MemoryRowView {
  const count = num(p['count']);
  const tokens = num(p['total_tokens']);
  const lines = new Lines();
  lines.add('Memories', count);
  lines.add('Tokens', tokens);
  return {
    op: 'retrieve',
    summary: [
      count !== null ? plural(count, 'memory', 'memories') : null,
      tokens !== null ? `${formatCount(tokens)} tokens` : null,
    ]
      .filter(Boolean)
      .join(' · '),
    failed: false,
    details: lines.details,
  };
}

function inject(p: Payload): MemoryRowView {
  const stats = record(p['stats']);
  const retrieval = record(p['retrieval']);
  const count = num(p['count']);
  const tokens = num(p['total_tokens']);
  const latency = num(stats?.['latency_ms']);
  const errors = list(stats?.['errors']).map(String);
  const degraded = text(retrieval?.['degraded']);
  const perRetriever = counts(stats?.['per_retriever']);

  const lines = new Lines();
  lines.add('Injected', count !== null ? plural(count, 'memory', 'memories') : null);
  lines.add('Tokens', tokens);
  lines.add('Latency', latency !== null ? formatMs(latency) : null);
  lines.add('Candidates', num(stats?.['candidates_total']));
  lines.add('Per retriever', perRetriever);
  lines.add('Appended', num(p['appended']));
  lines.add('Already present', num(p['present']));
  lines.add('Blocks', num(stats?.['blocks']));
  const mode = text(retrieval?.['mode']);
  const age = num(retrieval?.['age_ms']);
  lines.add(
    'Retrieval',
    [mode, age !== null ? `${formatMs(age)} old` : null].filter(Boolean).join(', ') || null,
  );
  lines.add('Degraded', degraded, { error: true });
  for (const error of errors) lines.add('Error', error, { error: true });

  return {
    op: 'inject',
    summary: [
      count !== null ? `${count} injected` : null,
      tokens !== null ? `${formatCount(tokens)} tokens` : null,
      perRetriever,
      latency !== null ? formatMs(latency) : null,
      errors.length > 0 ? plural(errors.length, 'error', 'errors') : null,
    ]
      .filter(Boolean)
      .join(' · '),
    failed: errors.length > 0 || degraded !== null,
    details: lines.details,
  };
}

function verdict(p: Payload): MemoryRowView {
  const action = text(p['action']);
  const reason = text(p['reason']);
  const lines = new Lines();
  lines.add('Action', action);
  lines.add('Reason', reason);
  lines.add('New memory', text(p['new_id']), { id: true });
  for (const retired of list(p['retired'])) lines.add('Retired', text(retired), { id: true });
  return {
    op: 'verdict',
    summary: [action, reason].filter(Boolean).join(' · '),
    failed: false,
    details: lines.details,
  };
}

function store(p: Payload): MemoryRowView {
  const type = text(p['type']);
  const tokens = num(p['tokens']);
  const importance = num(p['importance']);
  const source = text(p['source']);
  const lines = new Lines();
  lines.add('Type', type);
  lines.add('Tokens', tokens);
  lines.add('Importance', importance);
  lines.add('Source', source);
  // The row's own `id` is the row's; the audit read sends the memory's as `memory_id`.
  lines.add('Memory', text(p['memory_id']), { id: true });
  return {
    op: 'store',
    summary: [
      type,
      tokens !== null ? `${formatCount(tokens)} tokens` : null,
      importance !== null ? `importance ${importance}` : null,
      source ? `from ${source}` : null,
    ]
      .filter(Boolean)
      .join(' · '),
    failed: false,
    details: lines.details,
  };
}

function dedup(p: Payload): MemoryRowView {
  const similarity = num(p['similarity']);
  const source = text(p['source']);
  const lines = new Lines();
  lines.add('Similarity', similarity);
  lines.add('Source', source);
  lines.add('Existing memory', text(p['existing_id']), { id: true });
  return {
    op: 'dedup',
    summary: [
      'duplicate, not stored',
      similarity !== null ? `similarity ${similarity}` : null,
      source ? `from ${source}` : null,
    ]
      .filter(Boolean)
      .join(' · '),
    failed: false,
    details: lines.details,
  };
}

function prefetch(p: Payload): MemoryRowView {
  const status = text(p['status']);
  const reason = text(p['reason']);
  const memories = num(p['memories']);
  const knowledge = num(p['knowledge']);
  const duration = num(p['duration_ms']);
  const budget = num(p['budget_s']);
  const errors = list(p['errors']).map(String);
  const lines = new Lines();
  lines.add('Status', status);
  lines.add('Reason', reason);
  lines.add('Memories', memories);
  lines.add('Knowledge notes', knowledge);
  lines.add('Duration', duration !== null ? formatMs(duration) : null);
  lines.add('Budget', budget !== null ? `${budget} s` : null);
  lines.add('Turn', num(p['turn']));
  for (const error of errors) lines.add('Error', error, { error: true });
  return {
    op: 'prefetch',
    summary: [
      [status, reason ? `(${reason})` : null].filter(Boolean).join(' '),
      memories !== null ? plural(memories, 'memory', 'memories') : null,
      knowledge !== null ? plural(knowledge, 'note', 'notes') : null,
      duration !== null ? formatMs(duration) : null,
      errors.length > 0 ? plural(errors.length, 'error', 'errors') : null,
    ]
      .filter(Boolean)
      .join(' · '),
    failed: errors.length > 0,
    details: lines.details,
  };
}

function knowledge(p: Payload): MemoryRowView {
  const count = num(p['count']);
  const byBinding = counts(p['counts_by_binding']);
  const lines = new Lines();
  lines.add('Notes', count);
  lines.add('By binding', byBinding);
  return {
    op: 'knowledge',
    summary: [count !== null ? plural(count, 'note', 'notes') : null, byBinding]
      .filter(Boolean)
      .join(' · '),
    failed: false,
    details: lines.details,
  };
}

function unavailable(p: Payload): MemoryRowView {
  const component = text(p['component']);
  const error = text(p['error']);
  const lines = new Lines();
  lines.add('Component', component);
  lines.add('Error type', text(p['error_type']));
  lines.add('Error', error, { error: true });
  return {
    op: 'unavailable',
    summary: [component, error].filter(Boolean).join(': ') || 'unavailable',
    failed: true,
    details: lines.details,
  };
}

/** A memory step of a type this version does not know: its scalar fields, as they are. */
function other(stepType: string, p: Payload): MemoryRowView {
  const lines = new Lines();
  const parts: string[] = [];
  for (const [key, value] of Object.entries(p)) {
    if (typeof value === 'string' || typeof value === 'number' || typeof value === 'boolean') {
      lines.add(key, String(value));
      parts.push(`${key} ${value}`);
    }
  }
  return {
    op: stepType.replace(/^memory_/, ''),
    summary: parts.join(' · '),
    failed: false,
    details: lines.details,
  };
}

/** The row's own fields; everything else on it is its payload. */
const ROW_FIELDS = new Set([
  '_id', 'id', 'job_id', 'agent_type', 'iteration', 'step_type', 'node_name', 'step_number',
  'timestamp', 'phase', 'phase_number', 'latency_ms', 'metadata',
]);

function payloadOf(entry: AuditEntry): Payload {
  const payload: Payload = {};
  for (const [key, value] of Object.entries(entry)) {
    if (!ROW_FIELDS.has(key)) payload[key] = value;
  }
  return payload;
}

/** What a memory row says, or null for a row that is not one. */
export function describeMemoryRow(entry: AuditEntry): MemoryRowView | null {
  const stepType = String(entry.step_type);
  if (!isMemoryStep(stepType)) return null;
  const payload = payloadOf(entry);
  switch (stepType) {
    case 'memory_retrieve':
      return retrieve(payload);
    case 'memory_inject':
      return inject(payload);
    case 'memory_verdict':
      return verdict(payload);
    case 'memory_store':
      return store(payload);
    case 'memory_dedup':
      return dedup(payload);
    case 'memory_prefetch':
      return prefetch(payload);
    case 'knowledge_inject':
      return knowledge(payload);
    case 'memory_unavailable':
    case 'kb_unavailable':
      return unavailable(payload);
    default:
      return other(stepType, payload);
  }
}

/** One thing in the list: a row, or a run of memory rows folded into one. */
export type TraceItem =
  | { kind: 'row'; key: string; entry: AuditEntry }
  | { kind: 'memory-group'; key: string; rows: AuditEntry[] };

/**
 * Fold every run of two or more consecutive memory rows into one group.
 *
 * `rows` is the list as shown (either order). A group's key is its lowest
 * row id: a run at the live end grows by newer rows while the job runs, and
 * keeps its key, so it stays the same element and stays open if it was.
 * With `fold` false every row stands alone (the reader asked for memory rows
 * only).
 */
export function groupMemoryRuns(rows: readonly AuditEntry[], fold = true): TraceItem[] {
  const items: TraceItem[] = [];
  let run: AuditEntry[] = [];
  const flush = () => {
    if (run.length === 1) {
      items.push({ kind: 'row', key: run[0]._id, entry: run[0] });
    } else if (run.length > 1) {
      const lowest = run.reduce((min, row) => Math.min(min, Number(row._id)), Infinity);
      items.push({ kind: 'memory-group', key: `memory:${lowest}`, rows: run });
    }
    run = [];
  };
  for (const entry of rows) {
    if (fold && isMemoryStep(String(entry.step_type))) {
      run.push(entry);
      continue;
    }
    flush();
    items.push({ kind: 'row', key: entry._id, entry });
  }
  flush();
  return items;
}

export interface MemoryGroupView {
  /** "3 retrieve · 2 inject · 1 verdict". */
  summary: string;
  /** Rows in the group that report a failure. */
  failed: number;
  /** The lowest and the highest step number in the group. */
  firstStep: number;
  lastStep: number;
}

/** What a folded run of memory rows says in its one line. */
export function describeMemoryGroup(rows: readonly AuditEntry[]): MemoryGroupView {
  const byOp = new Map<string, number>();
  let failed = 0;
  let firstStep = Infinity;
  let lastStep = -Infinity;
  for (const row of rows) {
    const view = describeMemoryRow(row);
    const op = view?.op ?? String(row.step_type);
    byOp.set(op, (byOp.get(op) ?? 0) + 1);
    if (view?.failed) failed++;
    firstStep = Math.min(firstStep, row.step_number);
    lastStep = Math.max(lastStep, row.step_number);
  }
  return {
    summary: [...byOp].map(([op, count]) => `${count} ${op}`).join(' · '),
    failed,
    firstStep,
    lastStep,
  };
}
