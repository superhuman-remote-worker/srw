import { HttpClient, HttpErrorResponse } from '@angular/common/http';
import { computed, signal } from '@angular/core';
import { firstValueFrom, timeout } from 'rxjs';
import { environment } from '../environment';
import {
  FollowUpAction, mergeSubmissions, SessionSubmission, SubmissionCheckpoint,
  SubmissionIntent, SubmissionPage,
} from '../models/session-submission.model';
import { newRequestId } from '../util/request-id';
import { IndexedDbService } from './indexed-db.service';

interface Reader {
  key: string;
  url: string;
  checkpoint?: SubmissionCheckpoint;
  reading: boolean;
  dirty: boolean;
  timer?: ReturnType<typeof setTimeout>;
}

interface Receipt {
  accepted: boolean;
  item: SessionSubmission | null;
}

type Mutation = {type: 'resume'} |
  {type: 'edit'; item: SessionSubmission; content: string} |
  {type: 'remove'; item: SessionSubmission};

/** The submissions cursor is independent of the SSE replay cursor. Only a
 * successful read advances it. ACKs update visible rows by version but never
 * advance the cursor past another client's unseen change. */
export class SessionSubmissions {
  private reader: Reader | null = null;
  private readonly opening = signal<{turn: number; activation: string} | null>(null);
  private readonly capabilities = signal<Omit<SubmissionPage, 'items'> | null>(null);
  private readonly rows = signal<SessionSubmission[]>([]);
  private readonly liveCorrections = signal(new Set<string>());
  readonly items = computed(() => this.capabilities()?.conversation_revision === this.getRevision()
    ? this.rows() : []);
  readonly pending = computed(() => this.items().filter(item =>
    item.state !== 'removed' && item.state !== 'included' && item.state !== 'started' &&
    !this.liveCorrections().has(item.id)));
  readonly queued = computed(() => this.pending().filter(item =>
    item.state === 'waiting' || item.state === 'paused' || item.state === 'starting'));
  readonly corrections = computed(() => this.pending().filter(item =>
    item.state !== 'waiting' && item.state !== 'paused' && item.state !== 'starting'));
  // The handoff worker waits for explicit resolution of an uncertain
  // delivery, even when the ordinary queue contains 'waiting' rows.
  readonly uncertain = computed(() => this.corrections().some(item => item.state === 'uncertain'));
  readonly paused = computed(() => this.uncertain() || this.queued().some(item => item.state === 'paused'));
  // Legacy Queue is allowed only after an older server or a disabled
  // deployment is confirmed. A stale idle read, 5xx or in-flight bootstrap
  // must never let a busy send jump the server's waiting list.
  readonly stagesQueue = signal(false);
  readonly canQueue = computed(() => this.capabilities()?.can_queue === true);
  readonly steerEnabled = computed(() => this.capabilities()?.steer_enabled === true);
  readonly busy = signal(false);
  readonly error = signal<string | null>(null);
  private writeVersion = 0;

  constructor(
    private readonly http: HttpClient,
    private readonly cache: IndexedDbService,
    private readonly getRevision: () => number,
    private readonly refreshRevision: (revision: number) => void,
    private readonly reconcile: (items: SessionSubmission[]) => void,
  ) {}

  async attach(threadId: string, accountId: string): Promise<void> {
    this.detach();
    const reader: Reader = {
      key: JSON.stringify([accountId, threadId, 1]),
      url: `${environment.apiUrl}/persistent/threads/${threadId}/submissions`,
      reading: true,
      dirty: false,
    };
    this.reader = reader;
    this.stagesQueue.set(true);
    const cached = await this.cache.getSubmissions(reader.key).catch(() => undefined);
    if (reader !== this.reader) return;
    if (cached?.conversation_revision === this.getRevision()) reader.checkpoint = cached;
    // Confirm access before displaying any cached content.
    reader.reading = false;
    await this.refresh();
  }

  detach(): void {
    clearTimeout(this.reader?.timer);
    this.reader = null;
    this.opening.set(null);
    this.stagesQueue.set(false);
    this.capabilities.set(null);
    this.rows.set([]);
    this.liveCorrections.set(new Set());
    this.busy.set(false);
    this.error.set(null);
  }

  /** A hint arriving during a read requests one trailing reconciliation.
   * No overlapping requests, and switching A-B-A invalidates the first A. */
  async refresh(): Promise<void> {
    const reader = this.reader;
    if (!reader) return;
    if (reader.reading) {
      reader.dirty = true;
      return;
    }
    clearTimeout(reader.timer);
    reader.reading = true;
    reader.dirty = false;
    const writes = this.writeVersion;
    const previous = reader.checkpoint?.conversation_revision === this.getRevision()
      ? reader.checkpoint : undefined;
    try {
      const page = await firstValueFrom(this.http.get<SubmissionPage>(reader.url, {
        params: previous ? {after: previous.cursor} : {},
        headers: {'ngsw-bypass': 'true'},
      }).pipe(timeout(15000)));
      if (reader !== this.reader || !Number.isSafeInteger(page?.cursor) ||
          !Number.isSafeInteger(page.conversation_revision) || !Array.isArray(page.items)) return;
      if (page.conversation_revision < this.getRevision()) return;
      if (page.conversation_revision > this.getRevision()) {
        this.refreshRevision(page.conversation_revision);
      }
      if (!page.reset && previous && (page.conversation_revision !== previous.conversation_revision ||
          page.cursor < previous.cursor)) {
        reader.checkpoint = undefined;
        reader.dirty = true;
        return;
      }
      // A receipt beat a full read. Read again instead of losing that ACK.
      if (writes !== this.writeVersion) {
        reader.dirty = true;
        return;
      }
      const {items, ...caps} = page;
      this.capabilities.set(caps);
      const base = !page.reset && previous ? previous.items : [];
      const next = mergeSubmissions(base, items);
      this.rows.set(next);
      this.stagesQueue.set(caps.queue_enabled !== false || this.queued().length > 0);
      this.reconcile(next);
      if (previous && page.cursor === previous.cursor &&
          (!page.reset || (!next.length && !previous.items.length))) return;
      const snapshot = {key: reader.key, cursor: page.cursor,
        conversation_revision: page.conversation_revision, items: next};
      // On an aborted write the UI can still show the read. The next pull
      // starts at the last committed checkpoint and safely replays the gap.
      await this.cache.saveSubmissions(snapshot);
      reader.checkpoint = snapshot;
    } catch (error) {
      if (reader !== this.reader) return;
      const status = (error as HttpErrorResponse).status;
      if ([401, 403, 404, 405].includes(status)) {
        const legacy = (status === 404 || status === 405) &&
          !this.capabilities()?.queue_enabled && !this.queued().length;
        this.detach();
        this.stagesQueue.set(!legacy);
        await this.cache.clearSubmissions(reader.key).catch(() => {});
      } else if (status === 410) {
        reader.checkpoint = undefined;
        reader.dirty = !!previous;
      }
    } finally {
      if (reader === this.reader) {
        reader.reading = false;
        const active = this.canQueue() || this.pending().length > 0;
        reader.timer = setTimeout(() => void this.refresh(), reader.dirty ? 0 : active ? 2500 : 15000);
      }
    }
  }

  /** A confirmed inclusion can precede both the POST reply and its GET.
   * Keep the same correction out of the waiting list immediately. */
  observeCorrection(id: string): void {
    this.liveCorrections.update(ids => new Set(ids).add(id));
    void this.refresh();
  }

  /** A replacement worker can open the same turn number. Do not mix an
   * older GET's target with a newly observed turn.started. */
  observeOpening(turn: number, activation: unknown): void {
    this.opening.set(typeof activation === 'string' ? {turn, activation} : null);
  }

  canSteer(turn: number | undefined): boolean {
    const caps = this.capabilities();
    const opening = this.opening();
    return !!(turn && caps?.steer_enabled && caps.can_steer && caps.activation_id && caps.turn_id === turn &&
      (!opening || opening.turn !== turn || opening.activation === caps.activation_id) &&
      caps.conversation_revision === this.getRevision());
  }

  intent(action: FollowUpAction, turn?: number): SubmissionIntent | null {
    const caps = this.capabilities();
    // Between turn.started and the next GET, can_queue may still describe
    // an idle thread. Send to strict admission, which rechecks eligibility.
    if (action === 'steer' ? !this.canSteer(turn) :
        !(caps?.queue_enabled && (this.canQueue() || turn))) return null;
    return {
      request_id: newRequestId(), action,
      activation_id: caps?.turn_id === turn ? caps?.activation_id ?? null : null,
      target_turn_id: turn ?? null,
    };
  }

  private accept(item: SessionSubmission): void {
    this.writeVersion++;
    this.rows.update(previous => mergeSubmissions(previous, [item]));
  }

  async submit(intent: SubmissionIntent, content: string, revision: number): Promise<{
    ok: boolean; status: number; stale?: boolean;
  }> {
    const reader = this.reader;
    if (!reader) return {ok: false, status: 0};
    try {
      const receipt = await firstValueFrom(this.http.post<Receipt>(reader.url, {
        ...intent, content, expected_conversation_revision: revision,
      }).pipe(timeout(30000)));
      const item = receipt.item;
      if (receipt.accepted !== true || !item?.id || item.request_id !== intent.request_id ||
          item.action !== intent.action) return {ok: false, status: 0};
      if (reader === this.reader && revision === this.getRevision()) this.accept(item);
      return {ok: true, status: 200};
    } catch (error) {
      const status = (error as HttpErrorResponse).status ?? 0;
      // A conflict needs a human decision. A lost response retries the same
      // key and exact target, even if the preferred action has changed.
      return {ok: false, status, stale: [400, 403, 404, 409, 410, 422].includes(status)};
    } finally {
      if (reader === this.reader) void this.refresh();
    }
  }

  async mutate(action: Mutation): Promise<boolean> {
    const reader = this.reader;
    if (!reader || this.busy()) return false;
    this.busy.set(true);
    this.error.set(null);
    const command = {request_id: newRequestId(), expected_conversation_revision: this.getRevision()};
    const url = reader.url + (action.type === 'resume' ? '/resume' : '/' + action.item.id);
    const body = action.type === 'resume' ? command : {...command, expected_version: action.item.version};
    const request = action.type === 'resume' ? this.http.post<Receipt>(url, body)
      : action.type === 'edit' ? this.http.patch<Receipt>(url, {...body, content: action.content})
      : this.http.delete<Receipt>(url, {body});
    try {
      for (let attempt = 0; ; attempt++) {
        try {
          const receipt = await firstValueFrom(request.pipe(timeout(15000)));
          if (reader !== this.reader) return false;
          if (!receipt.accepted || (action.type !== 'resume' && receipt.item?.id !== action.item.id)) {
            this.error.set('chat.followUp.unconfirmed');
            return false;
          }
          if (receipt.item && command.expected_conversation_revision === this.getRevision()) {
            this.accept(receipt.item);
          }
          return true;
        } catch (error) {
          if (reader !== this.reader) return false;
          const {status, error: response} = error as HttpErrorResponse;
          if (attempt === 0 && (!status || status >= 500)) continue;
          if (status === 409 && response?.detail?.item) this.accept(response.detail.item);
          this.error.set(status === 409 ? 'chat.followUp.conflict' : 'chat.followUp.unconfirmed');
          return false;
        }
      }
    } finally {
      if (reader === this.reader) {
        this.busy.set(false);
        void this.refresh();
      }
    }
  }
}
