import { Injectable, inject, signal } from '@angular/core';
import { firstValueFrom } from 'rxjs';
import { ApiService } from './api.service';
import { AuditEntry, AuditFilterCategory } from '../models/audit.model';
import { KeysetTrace, LiveEndProbe, TraceOrder, readPage } from './keyset-trace';
import type { LiveTailSource } from './live-tail.service';

/**
 * True while a step waits for its result: a tool or model call is written
 * when it starts (`completed_at: null`) and completed by a later write.
 */
export function isOpenAuditEntry(entry: AuditEntry): boolean {
  return entry.started_at !== undefined && entry.completed_at === null;
}

/**
 * Paged, lazy audit-trace data source for the Agent Activity view.
 *
 * It fetches lean rows from `/api/jobs/{id}/audit?lean=true` a page at a time
 * (infinite scroll), filters server-side, and lazy-loads a step's heavy detail
 * (arguments / traceback / state / metadata) only when the row is expanded.
 * Nothing is downloaded up front and nothing is cached in IndexedDB.
 *
 * Paging and the live tail are the shared {@link KeysetTrace}: pages are
 * bounded by row id, so a job that writes while it is read never repeats or
 * skips a row, and {@link tail} reads what was written since. LiveTailService
 * calls `tail()` every few seconds while the job runs and AUTO is on.
 *
 * See knowledge-base/knowledge/features/debug_audit_view_refactor.md (Phase 2).
 */
@Injectable({ providedIn: 'root' })
export class AuditTraceService implements LiveTailSource {
  private readonly api = inject(ApiService);

  /** Lean rows fetched per page. The audit endpoint caps `limit` at 200. */
  private readonly PAGE_SIZE = 100;

  private readonly _jobId = signal<string | null>(null);
  readonly jobId = this._jobId.asReadonly();

  private readonly _filter = signal<AuditFilterCategory>('all');
  readonly filter = this._filter.asReadonly();

  private readonly list = new KeysetTrace<AuditEntry>({
    pageSize: this.PAGE_SIZE,
    idOf: (entry) => Number(entry._id),
    isOpen: isOpenAuditEntry,
    fetch: (query, signal) => {
      const jobId = this._jobId();
      if (!jobId) return Promise.resolve({ entries: [], total: 0, hasMore: false });
      return readPage(this.api.getAuditPage(jobId, query, this._filter()), signal);
    },
    onChanged: (rows) => this.refreshDetails(rows),
  });

  /** Row order: 'asc' = oldest first (chronological), 'desc' = newest first. */
  readonly order = this.list.order;
  /** Lean rows on screen, in the list's order. */
  readonly rows = this.list.rows;
  /** Total rows for the active job + filter. */
  readonly total = this.list.total;
  readonly loading = this.list.loading; // first page
  readonly loadingMore = this.list.loadingMore; // subsequent pages
  readonly refreshing = this.list.refreshing; // a refresh the reader asked for
  readonly error = this.list.error;
  /** More rows to page to (newer ones oldest-first, older ones newest-first). */
  readonly hasMore = this.list.hasMore;
  /** Rows that arrived while the reader was away from the live end. */
  readonly newCount = this.list.newCount;
  /** The edge new rows arrive at: bottom oldest-first, top newest-first. */
  readonly liveEdge = this.list.liveEdge;

  /** Heavy per-step detail, fetched lazily on expand, keyed by string id. */
  private readonly _details = signal<Record<string, AuditEntry>>({});

  /**
   * What the list shows: the job, the order and the filter, which the panel
   * takes from the selection and the reader's view (TraceViewService). The
   * three are applied together and read once; nothing is read when nothing
   * changed, so two panels on one trace do not load it twice.
   */
  async show(next: {
    jobId: string | null;
    order: TraceOrder;
    filter: AuditFilterCategory;
  }): Promise<void> {
    if (
      next.jobId === this._jobId() &&
      next.order === this.list.order() &&
      next.filter === this._filter()
    ) {
      return;
    }
    this._jobId.set(next.jobId);
    this._filter.set(next.filter);
    this._details.set({});
    if (!next.jobId) {
      this.list.clear();
      await this.list.setOrder(next.order);
      return;
    }
    await this.list.reload(next.order);
  }

  /** Select the job to trace, in the order and with the filter that are set. */
  setJob(jobId: string | null): Promise<void> {
    return this.show({ jobId, order: this.list.order(), filter: this._filter() });
  }

  /** Change the server-side filter and reload from the top. */
  setFilter(filter: AuditFilterCategory): Promise<void> {
    return this.show({ jobId: this._jobId(), order: this.list.order(), filter });
  }

  /** Change the sort order (server-side) and reload from the top. */
  setOrder(order: TraceOrder): Promise<void> {
    return this.show({ jobId: this._jobId(), order, filter: this._filter() });
  }

  /** Re-fetch from scratch (job change, filter change). */
  async reload(): Promise<void> {
    this._details.set({});
    if (!this._jobId()) {
      this.list.clear();
      return;
    }
    await this.list.reload();
  }

  /** Fetch the next page and append. Guards against in-flight / end-of-data. */
  loadMore(): Promise<void> {
    return this.list.loadMore();
  }

  /** Read the rows written since the last read, and the open ones again. */
  tail(): Promise<void> {
    return this.list.tail();
  }

  /** Bring the list up to date in place (the panel's and the picker's refresh). */
  refresh(): Promise<void> {
    return this.list.refresh();
  }

  /** The reader is back at the live end: show what was held back. */
  showNew(): void {
    this.list.showNew();
  }

  setLiveEndProbe(probe: LiveEndProbe | null): void {
    this.list.setLiveEndProbe(probe);
  }

  /** Lazily fetch a step's full detail (heavy payload + metadata). Cached. */
  async loadDetail(entry: AuditEntry): Promise<void> {
    const id = String(entry._id);
    if (!id || this._details()[id]) return;
    await this.fetchDetail(id);
  }

  /** The full detail for a row if loaded, else the lean row itself. */
  detailFor(entry: AuditEntry): AuditEntry {
    return this._details()[String(entry._id)] ?? entry;
  }

  /**
   * A step that was open when its detail was read has its result now: read
   * the detail again, or an expanded row would wait for its answer for ever.
   */
  private refreshDetails(rows: AuditEntry[]): void {
    for (const row of rows) {
      const id = String(row._id);
      if (this._details()[id]) void this.fetchDetail(id);
    }
  }

  private async fetchDetail(id: string): Promise<void> {
    const jobId = this._jobId();
    if (!jobId) return;
    const full = await firstValueFrom(this.api.getAuditStep(jobId, id));
    if (full && id === String(full._id) && jobId === this._jobId()) {
      this._details.update((d) => ({ ...d, [id]: full }));
    }
  }
}
