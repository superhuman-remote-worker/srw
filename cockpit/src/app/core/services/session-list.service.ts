import {Injectable, computed, inject, signal} from '@angular/core';
import {HttpClient, HttpContext} from '@angular/common/http';
import {type Observable, Subject, catchError, firstValueFrom, map, of} from 'rxjs';
import {environment} from '../environment';
import {VIEW_AS_OVERRIDE} from '../interceptors/view-as.interceptor';
import type {Thread} from '../models/api.model';
import {sessionDate} from '../util/session-recency';
import {UserService} from './user.service';

export type RecencyLabel = 'today' | 'yesterday' | 'earlier';
export interface ThreadGroup {
  label: RecencyLabel;
  threads: Thread[];
}

/** One page of the list as the server answers it. */
interface ThreadPage {
  threads?: Thread[];
  /** Null on the last page; absent on orchestrators predating the paging. */
  next_cursor?: string | null;
}

/** What happened to the shared list, for a page that shows more rows than it. */
export type SessionListChange =
  | {kind: 'refreshed'}
  | {kind: 'removed'; id: string}
  | {kind: 'renamed'; id: string; title: string};

/**
 * Single owner of the session list. Both the rail and /sessions read from
 * here — previously the page fetched inline and the rail had no access.
 *
 * It holds the first page: the sessions with the newest messages. The pages
 * after it belong to /sessions, since the rail replaces this list on every
 * navigation.
 */
@Injectable({providedIn: 'root'})
export class SessionListService {
  private readonly http = inject(HttpClient);
  private readonly userService = inject(UserService);

  private readonly _threads = signal<Thread[]>([]);
  private readonly _nextCursor = signal<string | null>(null);
  private readonly _loading = signal(false);
  private readonly _changes = new Subject<SessionListChange>();
  private refreshSerial = 0;

  readonly threads = this._threads.asReadonly();
  /** Where the page after `threads` begins; null when there is none. */
  readonly nextCursor = this._nextCursor.asReadonly();
  readonly changes = this._changes.asObservable();
  readonly loading = this._loading.asReadonly();

  /**
   * The rail's Recents. A session whose permanent Delete is still retiring
   * its runtime (a pinned one takes about a minute) is already gone from
   * here: the owner deleted it. /sessions reads `threads` and keeps the card
   * for its retry.
   *
   * Only the user's own sessions: an admin viewing all users' data gets
   * everyone's sessions in `threads` (the /sessions page shows them), but
   * the rail stays their own recent chats.
   */
  readonly grouped = computed<ThreadGroup[]>(() => {
    const buckets: Record<RecencyLabel, Thread[]> = {today: [], yesterday: [], earlier: []};
    const me = this.userService.currentUserId();
    for (const t of this._threads()) {
      if (t.retirement_permanent === true) continue;
      if (me && t.user_id && t.user_id !== me) continue;
      buckets[recency(sessionDate(t))].push(t);
    }
    return (['today', 'yesterday', 'earlier'] as const)
      .map((label) => ({label, threads: buckets[label]}))
      .filter((g) => g.threads.length > 0);
  });

  /**
   * In-place title patch, for callers that mutate a thread's title without
   * navigating (rename). Create and end both work incidentally — they
   * navigate, and the rail refreshes on NavigationEnd — but a rename is an
   * in-place mutation with no navigation of its own, so nothing else ever
   * tells this list about it. A no-op for an id this list doesn't carry
   * (nothing loaded yet, or a thread since removed elsewhere).
   */
  renameLocal(id: string, title: string): void {
    this._threads.update((threads) =>
      threads.map((t) => (t.id === id ? {...t, title} : t)),
    );
    this._changes.next({kind: 'renamed', id, title});
  }

  /** Drop a thread the owner just deleted, ahead of the re-read that confirms it. */
  removeLocal(id: string): void {
    this._threads.update((threads) => threads.filter((t) => t.id !== id));
    this._changes.next({kind: 'removed', id});
  }

  /**
   * The `limit` sessions after `cursor` (at most 200; for an admin on "All
   * data" as many of everyone else's). Leaves the shared list alone, and
   * fails when the request does.
   */
  readAfter(cursor: string, limit: number): Observable<{threads: Thread[]; nextCursor: string | null}> {
    return this.http.get<ThreadPage>(`${environment.apiUrl}/persistent/threads`, {
      params: {cursor, limit},
    }).pipe(map((page) => ({threads: page?.threads ?? [], nextCursor: page?.next_cursor ?? null})));
  }

  /**
   * The user's own sessions as the server has them now, for the project new
   * work starts in (core/util/new-work-project.ts): `threads` can be as old
   * as the last navigation. A failed read answers none, since the choice goes
   * on without it. Leaves the shared list alone.
   */
  readOwn(): Observable<Thread[]> {
    return this.http.get<{threads?: Thread[]}>(`${environment.apiUrl}/persistent/threads`, {
      context: new HttpContext().set(VIEW_AS_OVERRIDE, 'mine'),
    }).pipe(
      map((answer) => (Array.isArray(answer?.threads) ? answer.threads : [])),
      catchError(() => of([])),
    );
  }

  refresh(): Promise<void> {
    const serial = ++this.refreshSerial;
    this._loading.set(true);
    return firstValueFrom(
      this.http.get<ThreadPage>(`${environment.apiUrl}/persistent/threads`),
    ).then(
      (r) => {
        if (serial !== this.refreshSerial) return;
        this._threads.set(r?.threads ?? []);
        this._nextCursor.set(r?.next_cursor ?? null);
        this._loading.set(false);
        this._changes.next({kind: 'refreshed'});
      },
      () => {
        if (serial !== this.refreshSerial) return;
        // Leave _threads untouched: a transient failure should not blank
        // whatever was already on screen (or, for a first-ever load, it's
        // already the empty initial value — either way there's nothing to
        // clear here).
        this._loading.set(false);
      },
    );
  }
}

/** Calendar-day comparison, not elapsed hours: "yesterday" must mean yesterday. */
function recency(iso: string): RecencyLabel {
  const startOfDay = (d: Date) => new Date(d.getFullYear(), d.getMonth(), d.getDate()).getTime();
  const days = Math.round((startOfDay(new Date()) - startOfDay(new Date(iso))) / 86_400_000);
  if (days <= 0) return 'today';
  if (days === 1) return 'yesterday';
  return 'earlier';
}
