import { Signal, computed, signal } from '@angular/core';
import { Observable, timeout } from 'rxjs';

/**
 * A list of a job's rows that is paged by row id and can follow the job while
 * it runs. Agent Activity and Chat History each hold one.
 *
 * Why id bounds and not an offset: a running job appends rows. Under an
 * offset the second page of a newest-first list starts further back than the
 * reader's place by the number of rows written in between, so rows repeat
 * (the workbench showed #234...#229 followed by #295...#288). An id is a place
 * in the list itself.
 *
 * The three reads, all `GET ...?after_id=&before_id=&order=&limit=`:
 *
 * - first page:  `after_id=0` in the list's order (newest-first: the newest rows)
 * - more rows:   oldest-first `after_id=<newest shown>`, newest-first
 *                `before_id=<oldest shown>` ({@link loadMore})
 * - the tail:    `order=asc&after_id=<newest known>`, the rows written since
 *                ({@link tail}); LiveTailService calls it every few seconds
 *                while the job runs
 *
 * The live end is the edge new rows arrive at: the bottom of an oldest-first
 * list, the top of a newest-first one. A reader at the live end sees new rows
 * at once. A reader who scrolled away keeps their place: a newest-first list
 * holds new rows back (they would push the page down), an oldest-first list
 * appends them below the fold, and {@link newCount} says how many wait.
 */

export type TraceOrder = 'asc' | 'desc';
export type LiveEdge = 'top' | 'bottom';

/** One read: the next `limit` rows inside the exclusive id bounds, in `order`. */
export interface KeysetQuery {
  order: TraceOrder;
  afterId?: number;
  beforeId?: number;
  limit: number;
}

export interface KeysetPage<T> {
  entries: T[];
  /** Rows of the job for the active filter, whatever the bounds. */
  total: number;
  /** Rows remain inside the bounds past this page. */
  hasMore: boolean;
  error?: string;
}

export interface KeysetTraceOptions<T> {
  pageSize: number;
  /**
   * One read. `signal` aborts when the list is reloaded or cleared while the
   * read is under way; the read should then be cancelled ({@link readPage}).
   */
  fetch(query: KeysetQuery, signal: AbortSignal): Promise<KeysetPage<T>>;
  idOf(row: T): number;
  /**
   * True while a row can still change. An audit step is written when it starts
   * and completed by a later write, so the tail reads open rows again: from
   * the oldest one among the newest {@link OPEN_LOOKBACK} in its one read, and
   * the ones further back (a tool that runs while many other rows are
   * written, such as a delegated task) one row at a time.
   */
  isOpen?(row: T): boolean;
  /** Rows the tail read again and found changed. */
  onChanged?(rows: T[]): void;
}

/** What a view gives the list so it knows whether the reader is at the live end. */
export type LiveEndProbe = () => boolean;

/** How far back from the newest row the tail's one read reaches for an open row. */
export const OPEN_LOOKBACK = 50;

/** Open rows further back than that which one tail call reads again, one row each. */
export const FAR_OPEN_PER_TAIL = 4;

/** Pages one tail call reads at most; the next call goes on from there. */
const MAX_TAIL_PAGES = 5;

/** A read that has not answered after this long is given up, so the next one can run. */
export const READ_TIMEOUT_MS = 30_000;

/**
 * The first value of an HTTP read as a promise, for {@link KeysetTraceOptions.fetch}.
 * When `signal` aborts first the request is cancelled and the read answers
 * with an empty failed page, which the list ignores. A read that takes
 * longer than {@link READ_TIMEOUT_MS} rejects.
 */
export function readPage<T>(
  source: Observable<KeysetPage<T>>,
  signal: AbortSignal,
): Promise<KeysetPage<T>> {
  const superseded: KeysetPage<T> = { entries: [], total: 0, hasMore: false, error: 'superseded' };
  if (signal.aborted) return Promise.resolve(superseded);
  return new Promise((resolve, reject) => {
    const cancel = () => {
      subscription.unsubscribe();
      resolve(superseded);
    };
    const settle = () => signal.removeEventListener('abort', cancel);
    const subscription = source.pipe(timeout({ first: READ_TIMEOUT_MS })).subscribe({
      next: (page) => {
        settle();
        resolve(page);
      },
      error: (error) => {
        settle();
        reject(error);
      },
    });
    signal.addEventListener('abort', cancel, { once: true });
  });
}

export class KeysetTrace<T> {
  private readonly _order = signal<TraceOrder>('asc');
  /** Row order: 'asc' = oldest first, 'desc' = newest first. */
  readonly order = this._order.asReadonly();

  /** The rows on screen, oldest first whatever the order. */
  private readonly shown = signal<T[]>([]);
  /** Newest-first only: rows the tail read while the reader was elsewhere. */
  private readonly held = signal<T[]>([]);

  /** The rows on screen, in the list's order. */
  readonly rows: Signal<T[]> = computed(() =>
    this._order() === 'asc' ? this.shown() : [...this.shown()].reverse(),
  );

  private readonly _total = signal(0);
  /** Rows of the job for the active filter. */
  readonly total = this._total.asReadonly();

  private readonly _hasMore = signal(false);
  /** More rows to page to: newer ones oldest-first, older ones newest-first. */
  readonly hasMore = this._hasMore.asReadonly();

  readonly loading = signal(false); // first page
  readonly loadingMore = signal(false); // further pages
  readonly refreshing = signal(false); // a refresh the reader asked for
  readonly error = signal<string | null>(null);

  private readonly _newCount = signal(0);
  /** Rows that arrived while the reader was away from the live end. */
  readonly newCount = this._newCount.asReadonly();

  /** The edge new rows arrive at. */
  readonly liveEdge: Signal<LiveEdge> = computed(() =>
    this._order() === 'asc' ? 'bottom' : 'top',
  );

  /** Bumped by every reload, so a stale answer cannot overwrite a newer list. */
  private epoch = 0;
  /** False until something is selected: nothing to read. */
  private active = false;
  private tailInFlight: Promise<void> | null = null;
  /** Where the next tail call starts among the far open rows, so each gets its turn. */
  private farOpenTurn = 0;
  /** Aborted when the list is reloaded or cleared: cancels the reads under way. */
  private reads = new AbortController();
  private probe: LiveEndProbe | null = null;

  constructor(private readonly options: KeysetTraceOptions<T>) {}

  /**
   * The view's answer to "is the reader at the live end?". Without a view
   * (nothing rendered yet) the reader counts as being there.
   */
  setLiveEndProbe(probe: LiveEndProbe | null): void {
    this.probe = probe;
  }

  /** Drop everything; nothing is selected. */
  clear(): void {
    this.epoch++;
    this.active = false;
    this.supersede();
    this.reset();
  }

  /**
   * Read the first page again from scratch (job, filter or order changed),
   * in `order` when one is given: a job and an order that change together
   * are one read.
   */
  async reload(order?: TraceOrder): Promise<void> {
    const token = ++this.epoch;
    this.active = true;
    this.supersede();
    this.reset();
    if (order && order !== this._order()) this._order.set(order);
    this.loading.set(true);
    try {
      const page = await this.read({
        order: this._order(),
        afterId: 0,
        limit: this.options.pageSize,
      });
      if (token !== this.epoch) return;
      if (page.error) this.error.set(page.error);
      this.shown.set(this.oldestFirst(page.entries));
      this._total.set(Math.max(page.total, page.entries.length));
      this._hasMore.set(page.hasMore);
    } catch (e) {
      if (token === this.epoch) {
        this.error.set(e instanceof Error ? e.message : 'Failed to load');
      }
    } finally {
      if (token === this.epoch) this.loading.set(false);
    }
  }

  /** Change the order and read the first page in it. */
  async setOrder(order: TraceOrder): Promise<void> {
    if (order === this._order()) return;
    this._order.set(order);
    if (this.active) await this.reload();
  }

  /** The next page away from where the list starts. */
  async loadMore(): Promise<void> {
    if (!this.active || this.loading() || this.loadingMore() || !this._hasMore()) return;
    const token = this.epoch;
    const { idOf, pageSize } = this.options;

    this.loadingMore.set(true);
    try {
      // One request per list: a tail read that is under way goes first.
      if (this.tailInFlight) await this.tailInFlight;
      const shown = this.shown();
      if (token !== this.epoch || !this._hasMore() || shown.length === 0) return;
      const query: KeysetQuery =
        this._order() === 'asc'
          ? { order: 'asc', afterId: idOf(shown[shown.length - 1]), limit: pageSize }
          : { order: 'desc', beforeId: idOf(shown[0]), limit: pageSize };
      const page = await this.read(query);
      if (token !== this.epoch || page.error) return;
      const more = this.oldestFirst(page.entries);
      this.shown.update((rows) => (query.order === 'asc' ? [...rows, ...more] : [...more, ...rows]));
      this._hasMore.set(page.hasMore);
      this.raiseTotal(page.total);
    } catch {
      // Transient; the rows stay and scrolling again retries.
    } finally {
      if (token === this.epoch) this.loadingMore.set(false);
    }
  }

  /**
   * Read the rows written since the last read. One request at a time: a call
   * made while one is under way joins it, and a call made while a page is
   * being loaded does nothing, so a slow server never has a queue of these.
   */
  tail(): Promise<void> {
    if (!this.active || this.loading() || this.loadingMore()) return Promise.resolve();
    if (this.tailInFlight) return this.tailInFlight;
    const run: Promise<void> = this.readTail(this.epoch)
      .catch(() => undefined) // transient; the next call reads from the same place
      .finally(() => {
        if (this.tailInFlight === run) this.tailInFlight = null;
      });
    this.tailInFlight = run;
    return run;
  }

  /**
   * Bring the list up to date in place. A list that never loaded is loaded
   * again from the top.
   */
  async refresh(): Promise<void> {
    if (!this.active) return;
    this.refreshing.set(true);
    try {
      if (this.error() || this.known() === 0) await this.reload();
      else await this.tail();
    } finally {
      this.refreshing.set(false);
    }
  }

  /** The reader is at the live end: show what was held back. */
  showNew(): void {
    const held = this.held();
    if (held.length > 0) {
      this.held.set([]);
      this.shown.update((rows) => this.inIdOrder([...rows, ...held]));
    }
    if (this._newCount() !== 0) this._newCount.set(0);
  }

  /** Swap one row for a fuller copy of itself (a detail read). */
  replaceRow(id: number, row: T): void {
    const { idOf } = this.options;
    const swap = (rows: T[]) => rows.map((r) => (idOf(r) === id ? row : r));
    this.shown.update(swap);
    if (this.held().length > 0) this.held.update(swap);
  }

  // -- internals ------------------------------------------------------------

  private read(query: KeysetQuery): Promise<KeysetPage<T>> {
    return this.options.fetch(query, this.reads.signal);
  }

  /** Cancel the reads under way: their answers are for a list that is gone. */
  private supersede(): void {
    this.reads.abort();
    this.reads = new AbortController();
    this.tailInFlight = null;
  }

  private reset(): void {
    this.shown.set([]);
    this.held.set([]);
    this._total.set(0);
    this._hasMore.set(false);
    this._newCount.set(0);
    this.error.set(null);
    this.loading.set(false);
    this.loadingMore.set(false);
  }

  private known(): number {
    return this.shown().length + this.held().length;
  }

  private async readTail(token: number): Promise<void> {
    const { idOf, pageSize } = this.options;

    if (this._order() === 'asc' && this._hasMore()) {
      // The reader has not paged to the newest rows yet, so there is nothing
      // to append to: only the count moves, and "Load more" with it.
      const shown = this.shown();
      const newest = shown.length > 0 ? idOf(shown[shown.length - 1]) : 0;
      const page = await this.read({ order: 'asc', afterId: newest, limit: 1 });
      if (token === this.epoch && !page.error) this.raiseTotal(page.total);
      return;
    }

    // Open rows the read below will not reach: looked up before it moves on.
    const farOpen = this.farOpenRows(this.tailCursor());

    for (let read = 0; read < MAX_TAIL_PAGES; read++) {
      const page = await this.read({ order: 'asc', afterId: this.tailCursor(), limit: pageSize });
      if (token !== this.epoch || page.error) return;
      this.merge(page.entries);
      this.raiseTotal(page.total);
      if (!page.hasMore) break;
    }

    // One row each: the bounds on both sides of its id leave nothing else.
    for (const row of farOpen) {
      const id = idOf(row);
      const page = await this.read({ order: 'asc', afterId: id - 1, beforeId: id + 1, limit: 1 });
      if (token !== this.epoch) return;
      if (!page.error) this.merge(page.entries);
    }
  }

  /**
   * Up to {@link FAR_OPEN_PER_TAIL} loaded rows that are still open and lie
   * at or before `cursor`, taken in turns so that none is starved by rows
   * that never complete (a step whose process died stays open for good).
   */
  private farOpenRows(cursor: number): T[] {
    const { idOf, isOpen } = this.options;
    if (!isOpen) return [];
    const far = this.shown().filter((row) => idOf(row) <= cursor && isOpen(row));
    if (far.length <= FAR_OPEN_PER_TAIL) return far;
    const start = this.farOpenTurn % far.length;
    this.farOpenTurn = start + FAR_OPEN_PER_TAIL;
    return [...far, ...far].slice(start, start + FAR_OPEN_PER_TAIL);
  }

  /**
   * The id the tail reads after: the newest known row, or just before the
   * oldest row that is still open among the newest {@link OPEN_LOOKBACK}.
   */
  private tailCursor(): number {
    const { idOf, isOpen } = this.options;
    const newest = [...this.shown().slice(-OPEN_LOOKBACK), ...this.held()].slice(-OPEN_LOOKBACK);
    if (newest.length === 0) return 0;
    if (isOpen) {
      const open = newest.find(isOpen);
      if (open) return idOf(open) - 1;
    }
    return idOf(newest[newest.length - 1]);
  }

  /** Fold a tail page in: known rows are replaced where they changed, new rows added. */
  private merge(entries: T[]): void {
    if (entries.length === 0) return;
    const { idOf } = this.options;
    const incoming = new Map(entries.map((row) => [idOf(row), row] as const));
    const changed: T[] = [];
    const patch = (rows: T[]): T[] => {
      let touched = false;
      const next = rows.map((row) => {
        const fresh = incoming.get(idOf(row));
        if (fresh === undefined) return row;
        incoming.delete(idOf(row));
        if (sameRow(row, fresh)) return row;
        touched = true;
        changed.push(fresh);
        return fresh;
      });
      return touched ? next : rows;
    };

    const shown = patch(this.shown());
    const held = patch(this.held());
    const added = [...incoming.values()];

    if (added.length === 0) {
      if (shown !== this.shown()) this.shown.set(shown);
      if (held !== this.held()) this.held.set(held);
    } else if (this.probe ? this.probe() : true) {
      this.held.set([]);
      this.shown.set(this.inIdOrder([...shown, ...held, ...added]));
      this._newCount.set(0);
    } else if (this._order() === 'desc') {
      if (shown !== this.shown()) this.shown.set(shown);
      this.held.set(this.inIdOrder([...held, ...added]));
      this._newCount.update((n) => n + added.length);
    } else {
      this.shown.set(this.inIdOrder([...shown, ...added]));
      this._newCount.update((n) => n + added.length);
    }

    if (changed.length > 0) this.options.onChanged?.(changed);
  }

  /** The count never falls below what is already loaded. */
  private raiseTotal(total: number): void {
    const next = Math.max(total, this.known());
    if (next !== this._total()) this._total.set(next);
  }

  private oldestFirst(entries: T[]): T[] {
    return this.inIdOrder([...entries]);
  }

  /** Sort by id only when the rows are not already in order (the usual case). */
  private inIdOrder(rows: T[]): T[] {
    const { idOf } = this.options;
    for (let i = 1; i < rows.length; i++) {
      if (idOf(rows[i - 1]) > idOf(rows[i])) {
        return rows.sort((a, b) => idOf(a) - idOf(b));
      }
    }
    return rows;
  }
}

function sameRow<T>(a: T, b: T): boolean {
  return a === b || JSON.stringify(a) === JSON.stringify(b);
}
