import { Injectable, inject, signal } from '@angular/core';
import { firstValueFrom } from 'rxjs';
import { ApiService } from './api.service';
import { ChatEntry } from '../models/chat.model';
import { KeysetTrace, LiveEndProbe, TraceOrder, readPage } from './keyset-trace';
import type { LiveTailSource } from './live-tail.service';

/**
 * Paged, lazy chat-history data source for the workbench Chat panel.
 *
 * Fetches conversation turns from `/api/jobs/{id}/chat` a page at a time
 * (infinite scroll), driven directly by the selected job. Nothing is
 * downloaded up front, so it scales to large jobs that previously 504'd the
 * bulk endpoint.
 *
 * Pages are fetched with `lean=true` (previews + truncated markers only, no
 * full message bodies); when the user expands a truncated message or tool
 * result, `hydrateEntry()` fetches the complete turn from
 * `/api/jobs/{id}/chat/entry/{id}` and swaps it into `rows` in place — same
 * lean-list + detail-fetch split as the audit trace.
 *
 * Paging and the live tail are the shared {@link KeysetTrace}, as in
 * AuditTraceService: pages are bounded by turn id and {@link tail} reads the
 * turns written since. A turn is complete when it is written, so the tail
 * never reads one twice.
 *
 * See knowledge-base/knowledge/features/debug_audit_view_refactor.md (Phase 2c / P3).
 */
@Injectable({ providedIn: 'root' })
export class ChatTraceService implements LiveTailSource {
  private readonly api = inject(ApiService);

  /** Turns fetched per page. The chat endpoint caps `limit` at 200. */
  private readonly PAGE_SIZE = 100;

  private readonly _jobId = signal<string | null>(null);
  readonly jobId = this._jobId.asReadonly();

  private readonly list = new KeysetTrace<ChatEntry>({
    pageSize: this.PAGE_SIZE,
    idOf: (entry) => Number(entry._id),
    fetch: (query, signal) => {
      const jobId = this._jobId();
      if (!jobId) return Promise.resolve({ entries: [], total: 0, hasMore: false });
      return readPage(this.api.getChatPage(jobId, query), signal);
    },
  });

  /** Turn order: 'asc' = oldest first (the default), 'desc' = newest first. */
  readonly order = this.list.order;
  /** Turns on screen, in the list's order. */
  readonly rows = this.list.rows;
  /** Total turns for the active job. */
  readonly total = this.list.total;
  readonly loading = this.list.loading; // first page
  readonly loadingMore = this.list.loadingMore; // subsequent pages
  readonly refreshing = this.list.refreshing; // a refresh the reader asked for
  readonly error = this.list.error;
  /** More turns to page to (newer ones oldest-first, older ones newest-first). */
  readonly hasMore = this.list.hasMore;
  /** Turns that arrived while the reader was away from the live end. */
  readonly newCount = this.list.newCount;
  /** The edge new turns arrive at: bottom oldest-first, top newest-first. */
  readonly liveEdge = this.list.liveEdge;

  /** In-flight per-entry hydrations (dedupe concurrent expands). */
  private hydrations = new Map<string, Promise<boolean>>();

  /**
   * What the list shows: the job and the order, which the panel takes from
   * the selection and the reader's view (TraceViewService). The two are
   * applied together and read once; nothing is read when nothing changed.
   */
  async show(next: { jobId: string | null; order: TraceOrder }): Promise<void> {
    if (next.jobId === this._jobId() && next.order === this.list.order()) return;
    this._jobId.set(next.jobId);
    this.hydrations.clear();
    if (!next.jobId) {
      this.list.clear();
      await this.list.setOrder(next.order);
      return;
    }
    await this.list.reload(next.order);
  }

  /** Select the job to show chat for, in the order that is set. No-op if unchanged. */
  setJob(jobId: string | null): Promise<void> {
    return this.show({ jobId, order: this.list.order() });
  }

  /** Change the order and reload from the top. */
  setOrder(order: TraceOrder): Promise<void> {
    return this.show({ jobId: this._jobId(), order });
  }

  /** Re-fetch from the first page (job change). */
  async reload(): Promise<void> {
    this.hydrations.clear();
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

  /** Read the turns written since the last read. */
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

  /**
   * Replace one lean row with its full detail (complete message bodies).
   *
   * Used when the user expands a truncated message/tool result. Resolves true
   * once the row in `rows` carries full content; concurrent calls for the
   * same entry share one request.
   */
  hydrateEntry(entryId: string): Promise<boolean> {
    const jobId = this._jobId();
    if (!jobId) return Promise.resolve(false);
    const inflight = this.hydrations.get(entryId);
    if (inflight) return inflight;

    const promise = (async () => {
      try {
        const full = await firstValueFrom(this.api.getChatEntry(jobId, entryId));
        if (!full || jobId !== this._jobId()) return false;
        // The detail read does not number the turn; keep the list's number.
        const lean = this.list.rows().find((row) => row._id === entryId);
        if (!lean) return false;
        this.list.replaceRow(Number(entryId), {
          ...full,
          turn_number: full.turn_number ?? lean.turn_number,
        });
        return true;
      } catch {
        return false; // transient; the preview stays usable
      } finally {
        this.hydrations.delete(entryId);
      }
    })();
    this.hydrations.set(entryId, promise);
    return promise;
  }
}
