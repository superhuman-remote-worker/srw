import {describe, expect, it} from 'vitest';
import {NEVER, Subject, defer, of, throwError} from 'rxjs';
import {
  FAR_OPEN_PER_TAIL,
  KeysetPage,
  KeysetQuery,
  KeysetTrace,
  OPEN_LOOKBACK,
  readPage,
} from './keyset-trace';

interface Row {
  id: number;
  open?: boolean;
  text?: string;
}

/**
 * A job's rows on a server that answers keyset reads the way the audit and
 * chat endpoints do: exclusive id bounds, `limit` rows in `order`, `hasMore`
 * for rows left inside the bounds, `total` for the whole job.
 */
class FakeJob {
  rows: Row[] = [];
  queries: KeysetQuery[] = [];
  failing = false;
  /** When set, reads wait here until released. */
  gate: Promise<void> | null = null;
  /** The cancel signal each read was given. */
  signals: AbortSignal[] = [];

  write(...ids: number[]): void {
    for (const id of ids) this.rows.push({id});
  }

  fetch = async (query: KeysetQuery, signal: AbortSignal): Promise<KeysetPage<Row>> => {
    this.queries.push(query);
    this.signals.push(signal);
    if (this.gate) await this.gate;
    if (this.failing) return {entries: [], total: 0, hasMore: false, error: 'down'};
    let inside = this.rows.filter(
      (r) =>
        (query.afterId === undefined || r.id > query.afterId) &&
        (query.beforeId === undefined || r.id < query.beforeId),
    );
    inside = [...inside].sort((a, b) => (query.order === 'asc' ? a.id - b.id : b.id - a.id));
    return {
      entries: inside.slice(0, query.limit).map((r) => ({...r})),
      total: this.rows.length,
      hasMore: inside.length > query.limit,
    };
  };
}

function trace(job: FakeJob, pageSize = 3): KeysetTrace<Row> {
  return new KeysetTrace<Row>({
    pageSize,
    fetch: job.fetch,
    idOf: (r) => r.id,
    isOpen: (r) => r.open === true,
  });
}

const ids = (t: KeysetTrace<Row>) => t.rows().map((r) => r.id);

describe('KeysetTrace paging', () => {
  it('reads the first page from the start, oldest first', async () => {
    const job = new FakeJob();
    job.write(1, 2, 3, 4, 5);
    const t = trace(job);
    await t.reload();
    expect(job.queries[0]).toEqual({order: 'asc', afterId: 0, limit: 3});
    expect(ids(t)).toEqual([1, 2, 3]);
    expect(t.total()).toBe(5);
    expect(t.hasMore()).toBe(true);
    expect(t.liveEdge()).toBe('bottom');
  });

  it('pages oldest-first by the newest id shown', async () => {
    const job = new FakeJob();
    job.write(1, 2, 3, 4, 5);
    const t = trace(job);
    await t.reload();
    await t.loadMore();
    expect(job.queries[1]).toEqual({order: 'asc', afterId: 3, limit: 3});
    expect(ids(t)).toEqual([1, 2, 3, 4, 5]);
    expect(t.hasMore()).toBe(false);
  });

  it('newest-first: a second page loaded while the job writes neither repeats nor skips', async () => {
    // The workbench showed #234...#229 followed by #295...#288: an offset
    // counts from a top that moved.
    const job = new FakeJob();
    job.write(1, 2, 3, 4, 5, 6, 7);
    const t = trace(job);
    await t.setOrder('desc');
    await t.reload();
    expect(ids(t)).toEqual([7, 6, 5]);
    expect(t.liveEdge()).toBe('top');

    job.write(8, 9, 10); // the job goes on
    await t.loadMore();
    expect(job.queries.at(-1)).toEqual({order: 'desc', beforeId: 5, limit: 3});
    expect(ids(t)).toEqual([7, 6, 5, 4, 3, 2]);
    await t.loadMore();
    expect(ids(t)).toEqual([7, 6, 5, 4, 3, 2, 1]);
    expect(t.hasMore()).toBe(false);
    expect(new Set(ids(t)).size).toBe(ids(t).length);
  });

  it('a reload can change the order with it: one read, not two', async () => {
    // Another job is selected whose remembered view is newest first.
    const job = new FakeJob();
    job.write(1, 2, 3, 4, 5);
    const list = trace(job);
    await list.reload('desc');
    expect(job.queries).toEqual([{order: 'desc', afterId: 0, limit: 3}]);
    expect(list.order()).toBe('desc');
    expect(list.rows().map((r) => r.id)).toEqual([5, 4, 3]);
    expect(list.liveEdge()).toBe('top');
  });

  it('a failed page keeps the rows and the chance to try again', async () => {
    const job = new FakeJob();
    job.write(1, 2, 3, 4, 5);
    const t = trace(job);
    await t.reload();
    job.failing = true;
    await t.loadMore();
    expect(ids(t)).toEqual([1, 2, 3]);
    expect(t.hasMore()).toBe(true);
    expect(t.total()).toBe(5);
    job.failing = false;
    await t.loadMore();
    expect(ids(t)).toEqual([1, 2, 3, 4, 5]);
  });

  it('a newer reload wins over an older answer still on its way', async () => {
    const job = new FakeJob();
    job.write(1, 2);
    const t = trace(job);
    let release!: () => void;
    job.gate = new Promise<void>((r) => (release = r));
    const slow = t.reload();
    job.gate = null;
    job.write(3);
    await t.reload();
    release();
    await slow;
    expect(ids(t)).toEqual([1, 2, 3]);
    expect(t.loading()).toBe(false);
  });
});

describe('KeysetTrace live tail', () => {
  it('appends the rows written since, and the count rises with them', async () => {
    const job = new FakeJob();
    job.write(1, 2);
    const t = trace(job);
    await t.reload();
    expect(t.total()).toBe(2);

    job.write(3, 4);
    await t.tail();
    expect(job.queries.at(-1)).toEqual({order: 'asc', afterId: 2, limit: 3});
    expect(ids(t)).toEqual([1, 2, 3, 4]);
    expect(t.total()).toBe(4);
    expect(t.newCount()).toBe(0); // no view: the reader counts as at the live end
  });

  it('reads on until it has caught up when more than a page was written', async () => {
    const job = new FakeJob();
    job.write(1);
    const t = trace(job);
    await t.reload();
    job.write(2, 3, 4, 5, 6, 7, 8);
    await t.tail();
    expect(ids(t)).toEqual([1, 2, 3, 4, 5, 6, 7, 8]);
  });

  it('starts from nothing: a job that had no rows when it was opened', async () => {
    const job = new FakeJob();
    const t = trace(job);
    await t.reload();
    expect(ids(t)).toEqual([]);
    job.write(1, 2);
    await t.tail();
    expect(job.queries.at(-1)).toEqual({order: 'asc', afterId: 0, limit: 3});
    expect(ids(t)).toEqual([1, 2]);
  });

  it('newest-first at the live end: new rows go on top', async () => {
    const job = new FakeJob();
    job.write(1, 2, 3);
    const t = trace(job);
    await t.setOrder('desc');
    await t.reload();
    job.write(4, 5);
    await t.tail();
    expect(job.queries.at(-1)).toEqual({order: 'asc', afterId: 3, limit: 3});
    expect(ids(t)).toEqual([5, 4, 3, 2, 1]);
  });

  it('newest-first, reader scrolled away: new rows are held back and counted', async () => {
    const job = new FakeJob();
    job.write(1, 2, 3);
    const t = trace(job);
    await t.setOrder('desc');
    await t.reload();
    t.setLiveEndProbe(() => false);

    job.write(4, 5);
    await t.tail();
    expect(ids(t)).toEqual([3, 2, 1]); // nothing moved under the reader
    expect(t.newCount()).toBe(2);
    expect(t.total()).toBe(5);

    job.write(6);
    await t.tail();
    // The next read starts after the newest held row, not the newest shown.
    expect(job.queries.at(-1)).toEqual({order: 'asc', afterId: 5, limit: 3});
    expect(t.newCount()).toBe(3);

    t.showNew();
    expect(ids(t)).toEqual([6, 5, 4, 3, 2, 1]);
    expect(t.newCount()).toBe(0);
  });

  it('oldest-first, reader scrolled away: rows append below and are counted', async () => {
    const job = new FakeJob();
    job.write(1, 2);
    const t = trace(job);
    await t.reload();
    t.setLiveEndProbe(() => false);
    job.write(3, 4);
    await t.tail();
    expect(ids(t)).toEqual([1, 2, 3, 4]);
    expect(t.newCount()).toBe(2);
    t.showNew();
    expect(t.newCount()).toBe(0);
  });

  it('oldest-first with pages still to load: only the count moves', async () => {
    const job = new FakeJob();
    job.write(1, 2, 3, 4, 5);
    const t = trace(job);
    await t.reload(); // 1..3 of 5
    job.write(6, 7);
    await t.tail();
    expect(job.queries.at(-1)).toEqual({order: 'asc', afterId: 3, limit: 1});
    expect(ids(t)).toEqual([1, 2, 3]);
    expect(t.total()).toBe(7);
    expect(t.hasMore()).toBe(true);
    expect(t.newCount()).toBe(0);
  });

  it('reads an open row again until its result is there', async () => {
    const job = new FakeJob();
    job.rows = [{id: 1}, {id: 2, open: true}, {id: 3}];
    const changed: Row[] = [];
    const t = new KeysetTrace<Row>({
      pageSize: 10,
      fetch: job.fetch,
      idOf: (r) => r.id,
      isOpen: (r) => r.open === true,
      onChanged: (rows) => changed.push(...rows),
    });
    await t.reload();

    await t.tail();
    // From just before the open row: the bound is exclusive.
    expect(job.queries.at(-1)).toEqual({order: 'asc', afterId: 1, limit: 10});
    expect(changed).toEqual([]); // read again, nothing new in it
    const before = t.rows();
    await t.tail();
    expect(t.rows()).toBe(before); // an unchanged read sets nothing

    job.rows[1] = {id: 2, open: false, text: 'done'};
    job.write(4);
    await t.tail();
    expect(t.rows().map((r) => [r.id, r.text])).toEqual([
      [1, undefined],
      [2, 'done'],
      [3, undefined],
      [4, undefined],
    ]);
    expect(changed).toEqual([{id: 2, open: false, text: 'done'}]);
    await t.tail();
    expect(job.queries.at(-1)).toEqual({order: 'asc', afterId: 4, limit: 10});
  });

  it('reads an open row that fell far behind on its own, not everything after it', async () => {
    // A delegated task: its tool row stays open while the child writes
    // hundreds of rows under the same job.
    const job = new FakeJob();
    job.rows = [{id: 1, open: true}];
    for (let id = 2; id <= OPEN_LOOKBACK + 5; id++) job.rows.push({id});
    const newest = OPEN_LOOKBACK + 5;
    const t = trace(job, 200);
    await t.reload();

    const reads = job.queries.length;
    await t.tail();
    expect(job.queries.slice(reads)).toEqual([
      {order: 'asc', afterId: newest, limit: 200}, // the rows written since
      {order: 'asc', afterId: 0, beforeId: 2, limit: 1}, // row 1 alone
    ]);
    expect(t.rows()[0]).toEqual({id: 1, open: true});

    job.rows[0] = {id: 1, open: false, text: 'the child reported'};
    await t.tail();
    expect(t.rows()[0]).toEqual({id: 1, open: false, text: 'the child reported'});
    expect(t.rows().length).toBe(newest);

    const after = job.queries.length;
    await t.tail(); // nothing is open any more: one read
    expect(job.queries.length).toBe(after + 1);
  });

  it('takes far open rows in turns when there are many', async () => {
    // Steps whose process died stay open for good; they must not keep the
    // tail from ever looking at the others.
    const job = new FakeJob();
    const stuck = FAR_OPEN_PER_TAIL + 3;
    for (let id = 1; id <= stuck; id++) job.rows.push({id, open: true});
    for (let id = stuck + 1; id <= stuck + OPEN_LOOKBACK; id++) job.rows.push({id});
    const t = trace(job, 200);
    await t.reload();

    const looked = new Set<number>();
    for (let call = 0; call < 3; call++) {
      const reads = job.queries.length;
      await t.tail();
      const single = job.queries.slice(reads).filter((q) => q.limit === 1);
      expect(single.length).toBe(FAR_OPEN_PER_TAIL);
      for (const q of single) looked.add(q.beforeId! - 1);
    }
    expect([...looked].sort((a, b) => a - b)).toEqual(
      Array.from({length: stuck}, (_, i) => i + 1),
    );
  });

  it('keeps one request in flight when the server is slow', async () => {
    const job = new FakeJob();
    job.write(1);
    const t = trace(job);
    await t.reload();
    let release!: () => void;
    job.gate = new Promise<void>((r) => (release = r));
    const reads = job.queries.length;
    const first = t.tail();
    const second = t.tail();
    const third = t.tail();
    expect(second).toBe(first);
    expect(third).toBe(first);
    expect(job.queries.length).toBe(reads + 1);
    job.gate = null;
    release();
    await first;
    await t.tail();
    expect(job.queries.length).toBe(reads + 2);
  });

  it('a failed read changes nothing, and the next one reads from the same place', async () => {
    // While the orchestrator restarts the API answers with a page that is
    // not JSON; ApiService turns that into `{entries: [], total: 0, error}`.
    const job = new FakeJob();
    job.write(1, 2);
    const t = trace(job);
    await t.reload();
    job.write(3);
    job.failing = true;
    await t.tail();
    expect(ids(t)).toEqual([1, 2]);
    expect(t.total()).toBe(2);
    expect(t.error()).toBeNull();
    job.failing = false;
    await t.tail();
    expect(ids(t)).toEqual([1, 2, 3]);
    expect(t.total()).toBe(3);
  });

  it('a read that throws is swallowed the same way', async () => {
    const job = new FakeJob();
    job.write(1);
    let fail = false;
    const t = new KeysetTrace<Row>({
      pageSize: 3,
      fetch: (q, signal) => (fail ? Promise.reject(new Error('timeout')) : job.fetch(q, signal)),
      idOf: (r) => r.id,
    });
    await t.reload();
    fail = true;
    await expect(t.tail()).resolves.toBeUndefined();
    fail = false;
    job.write(2);
    await t.tail();
    expect(ids(t)).toEqual([1, 2]);
  });

  it('a page and the tail never read at the same time', async () => {
    const job = new FakeJob();
    job.write(1, 2, 3, 4, 5, 6, 7);
    const t = trace(job);
    await t.reload(); // 1..3, more to load: the tail only reads the count
    let release!: () => void;
    job.gate = new Promise<void>((r) => (release = r));
    const reads = job.queries.length;
    const tail = t.tail();
    const more = t.loadMore(); // the reader scrolls on while the tail is out
    expect(t.loadingMore()).toBe(true);
    await t.tail(); // a tick during the page load does nothing
    expect(job.queries.length).toBe(reads + 1);
    job.gate = null;
    release();
    await tail;
    await more;
    expect(job.queries.slice(reads)).toEqual([
      {order: 'asc', afterId: 3, limit: 1},
      {order: 'asc', afterId: 3, limit: 3},
    ]);
    expect(ids(t)).toEqual([1, 2, 3, 4, 5, 6]);
    expect(t.loadingMore()).toBe(false);
  });

  it('a reload cancels the reads that are under way', async () => {
    const job = new FakeJob();
    job.write(1, 2);
    const t = trace(job);
    await t.reload();
    job.gate = new Promise<void>(() => undefined); // never answers
    void t.tail();
    const tailSignal = job.signals.at(-1)!;
    expect(tailSignal.aborted).toBe(false);
    job.gate = null;
    await t.reload(); // the reader picked another job, filter or order
    expect(tailSignal.aborted).toBe(true);
    expect(job.signals.at(-1)!.aborted).toBe(false);
    t.clear();
    expect(job.signals.at(-1)!.aborted).toBe(true);
  });

  it('the answer for a job the reader left is dropped', async () => {
    const job = new FakeJob();
    job.write(1);
    const t = trace(job);
    await t.reload();
    let release!: () => void;
    job.gate = new Promise<void>((r) => (release = r));
    job.write(2);
    const stale = t.tail();
    job.gate = null;
    job.rows = [{id: 50}]; // another job
    await t.reload();
    release();
    await stale;
    expect(ids(t)).toEqual([50]);
  });

  it('does nothing before a job is selected or after it was cleared', async () => {
    const job = new FakeJob();
    const t = trace(job);
    await t.tail();
    await t.refresh();
    expect(job.queries).toEqual([]);
    job.write(1);
    await t.reload();
    t.clear();
    await t.tail();
    expect(job.queries.length).toBe(1);
    expect(ids(t)).toEqual([]);
  });
});

describe('KeysetTrace refresh', () => {
  it('brings a loaded list up to date in place', async () => {
    const job = new FakeJob();
    job.write(1, 2);
    const t = trace(job);
    await t.reload();
    job.write(3);
    const before = job.queries.length;
    await t.refresh();
    expect(job.queries.slice(before)).toEqual([{order: 'asc', afterId: 2, limit: 3}]);
    expect(ids(t)).toEqual([1, 2, 3]);
    expect(t.refreshing()).toBe(false);
  });

  it('loads again from the top after a failed first load', async () => {
    const job = new FakeJob();
    job.write(1, 2);
    job.failing = true;
    const t = trace(job);
    await t.reload();
    expect(t.error()).toBe('down');
    job.failing = false;
    await t.refresh();
    expect(t.error()).toBeNull();
    expect(ids(t)).toEqual([1, 2]);
  });

  it('replaceRow swaps one row for its fuller copy', async () => {
    const job = new FakeJob();
    job.write(1, 2);
    const t = trace(job);
    await t.reload();
    t.replaceRow(2, {id: 2, text: 'full'});
    expect(t.rows()).toEqual([{id: 1}, {id: 2, text: 'full'}]);
  });
});

describe('readPage', () => {
  const page: KeysetPage<Row> = {entries: [{id: 1}], total: 1, hasMore: false};

  it('answers with the first value of the read', async () => {
    await expect(readPage(of(page), new AbortController().signal)).resolves.toBe(page);
  });

  it('cancels the request when the list is superseded, and answers a page the list ignores', async () => {
    const request = new Subject<KeysetPage<Row>>();
    const reads = new AbortController();
    const answer = readPage(request, reads.signal);
    expect(request.observed).toBe(true);
    reads.abort();
    expect(request.observed).toBe(false); // unsubscribed: HttpClient aborts the XHR
    await expect(answer).resolves.toMatchObject({entries: [], error: 'superseded'});
  });

  it('does not start a request for a list that is already gone', async () => {
    const reads = new AbortController();
    reads.abort();
    let subscribed = false;
    const request = defer(() => {
      subscribed = true;
      return NEVER;
    });
    await expect(readPage<Row>(request, reads.signal)).resolves.toMatchObject({
      error: 'superseded',
    });
    expect(subscribed).toBe(false);
  });

  it('rejects when the read fails', async () => {
    await expect(
      readPage(throwError(() => new Error('boom')), new AbortController().signal),
    ).rejects.toThrow('boom');
  });
});
