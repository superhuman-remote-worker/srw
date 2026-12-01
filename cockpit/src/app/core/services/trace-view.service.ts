import { Injectable, computed, inject, signal } from '@angular/core';
import { AuditRowKind } from '../models/audit.model';
import { AUDIT_ROW_KINDS } from './audit-kinds';
import { JobContextService } from './job-context.service';
import type { TraceOrder } from './keyset-trace';

/**
 * How the workbench shows a job's rows: the sort order, and the row types
 * Agent Activity hides.
 *
 * The view is remembered in this browser (`localStorage`), so it is the same
 * after leaving the workbench, after a reload and for the next visit:
 *
 * - **Per job.** A job the reader changed the view on keeps that view, and
 *   shows it again when the job is selected again.
 * - **Per reader.** Every other job is shown the way the reader last set it,
 *   whichever job that was on. "Newest first" chosen once holds for the next
 *   job too.
 *
 * The view is derived from the selected job, not copied when the selection
 * changes: a panel that reads the job and the view in one effect sees the two
 * change together and loads once.
 *
 * Only the {@link MAX_JOBS} jobs changed last are kept.
 */

export interface TraceView {
  /** 'asc' = oldest first, 'desc' = newest first. */
  order: TraceOrder;
  /**
   * The row types Agent Activity hides, in the chips' order. The hidden ones
   * are stored, not the shown ones: a type added later is shown.
   */
  hidden: AuditRowKind[];
}

export const DEFAULT_TRACE_VIEW: TraceView = { order: 'asc', hidden: [] };

/** Where the views are remembered, per browser. */
export const TRACE_VIEW_STORAGE_KEY = 'workbench-view';

/** Jobs whose own view is kept; the ones changed longest ago are dropped. */
export const MAX_JOBS = 50;

interface StoredJobView extends TraceView {
  /** When the reader last changed this job's view (ms since the epoch). */
  at: number;
}

interface StoredViews {
  /** The view the reader set last, on whichever job. */
  last: TraceView;
  jobs: Record<string, StoredJobView>;
}

/** The given kinds without repeats and without unknown ones, in the chips' order. */
function kindsInOrder(kinds: Iterable<unknown>): AuditRowKind[] {
  const given = new Set(kinds);
  return AUDIT_ROW_KINDS.filter((kind) => given.has(kind));
}

/** A stored view, with anything this version does not know replaced by the default. */
function toView(raw: unknown): TraceView {
  const value = (raw ?? {}) as Partial<TraceView>;
  return {
    order: value.order === 'desc' ? 'desc' : 'asc',
    hidden: Array.isArray(value.hidden) ? kindsInOrder(value.hidden) : [],
  };
}

function readStored(): StoredViews {
  const empty: StoredViews = { last: DEFAULT_TRACE_VIEW, jobs: {} };
  try {
    const raw = localStorage.getItem(TRACE_VIEW_STORAGE_KEY);
    if (!raw) return empty;
    const parsed = JSON.parse(raw) as Partial<StoredViews> | null;
    if (!parsed || typeof parsed !== 'object') return empty;
    const jobs: Record<string, StoredJobView> = {};
    for (const [jobId, view] of Object.entries(parsed.jobs ?? {})) {
      const at = Number((view as StoredJobView | null)?.at);
      jobs[jobId] = { ...toView(view), at: Number.isFinite(at) ? at : 0 };
    }
    return { last: toView(parsed.last), jobs };
  } catch {
    return empty;
  }
}

@Injectable({ providedIn: 'root' })
export class TraceViewService {
  private readonly jobContext = inject(JobContextService);

  private readonly stored = signal<StoredViews>(readStored());

  /** The selected job's view: its own if the reader set one there, else the last one set. */
  readonly view = computed<TraceView>(() => {
    const jobId = this.jobContext.activeJobId();
    const stored = this.stored();
    const own = jobId ? stored.jobs[jobId] : undefined;
    return own ? { order: own.order, hidden: own.hidden } : stored.last;
  });

  /** Row order of the workbench's lists: 'asc' = oldest first, 'desc' = newest first. */
  readonly order = computed(() => this.view().order);

  /** The row types Agent Activity hides. Empty: every row is shown. */
  readonly hidden = computed<ReadonlySet<AuditRowKind>>(() => new Set(this.view().hidden), {
    equal: (a, b) => a.size === b.size && [...a].every((kind) => b.has(kind)),
  });

  setOrder(order: TraceOrder): void {
    this.change({ order });
  }

  /** Flip oldest-first ⇄ newest-first. */
  toggleOrder(): void {
    this.setOrder(this.order() === 'asc' ? 'desc' : 'asc');
  }

  /** Hide a row type, or show it again. */
  toggleKind(kind: AuditRowKind): void {
    const hidden = new Set(this.view().hidden);
    if (!hidden.delete(kind)) hidden.add(kind);
    this.change({ hidden: kindsInOrder(hidden) });
  }

  /** Show this row type and no other. */
  showOnly(kind: AuditRowKind): void {
    this.change({ hidden: AUDIT_ROW_KINDS.filter((other) => other !== kind) });
  }

  /** Show every row type. */
  showAll(): void {
    this.change({ hidden: [] });
  }

  /** The reader changed the view: it is the selected job's, and the one to start other jobs with. */
  private change(patch: Partial<TraceView>): void {
    const current = this.view();
    const next: TraceView = { ...current, ...patch };
    if (next.order === current.order && next.hidden.join() === current.hidden.join()) return;
    const jobId = this.jobContext.activeJobId();
    this.stored.update((stored) => {
      const jobs = { ...stored.jobs };
      if (jobId) {
        jobs[jobId] = { ...next, at: Date.now() };
        const ids = Object.keys(jobs);
        if (ids.length > MAX_JOBS) {
          ids
            .sort((a, b) => jobs[a].at - jobs[b].at)
            .slice(0, ids.length - MAX_JOBS)
            .forEach((id) => delete jobs[id]);
        }
      }
      return { last: next, jobs };
    });
    try {
      localStorage.setItem(TRACE_VIEW_STORAGE_KEY, JSON.stringify(this.stored()));
    } catch {
      // Storage is unavailable: the view holds for this visit.
    }
  }
}
