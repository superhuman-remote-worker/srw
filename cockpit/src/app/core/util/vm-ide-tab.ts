import type {Observable} from 'rxjs';

import type {IdeSessionStatus} from '../services/api.service';

/** A wake may take 15 minutes. A time, not a number of polls: a hidden page
 *  polls once a minute, and the waiting tab hides the page that opened it. */
export const VM_IDE_WAIT_MS = 15 * 60_000;
const POLL_MS = 3000;
/** One lost answer is no answer. Two in a row end the wait. */
const FAILED_POLLS = 2;

/** The IDE calls of one owner, a Job or a Session. */
export interface VmIdeCalls {
  /** Admit a lease; the VM wakes if it sleeps. */
  open(): Observable<IdeSessionStatus | null>;
  /** Start the IDE of the woken VM on that lease. */
  start(leaseId: string): Observable<IdeSessionStatus | null>;
  status(leaseId: string): Observable<IdeSessionStatus | null>;
  close(leaseId: string): Observable<void>;
}

/** Open the tab in the click itself: a browser refuses one that comes later. */
export function reserveVmIdeTab(waitingText: string): Window | null {
  const tab = window.open('', '_blank');
  if (!tab) return null;
  tab.opener = null;
  tab.document.title = waitingText;
  tab.document.body.textContent = waitingText;
  return tab;
}

function hasFailed(answer: IdeSessionStatus | null): boolean {
  return !answer || answer.status === 'unavailable' || answer.status === 'failed';
}

/**
 * The tab that waits for the IDE of a VM. It always ends: it shows the IDE, or
 * it closes together with its lease. `onEnd` runs once, with the key of the
 * message to show, or null when there is nothing to say.
 */
export class VmIdeTab {
  private readonly until = Date.now() + VM_IDE_WAIT_MS;
  private readonly timer = setInterval(() => this.tick(), POLL_MS);
  private readonly leave = () => this.abandon();
  private leaseId: string | null = null;
  /** One call at a time, so a late answer never overtakes a newer one. */
  private busy = true;
  private failedPolls = 0;
  private ended = false;

  constructor(
    readonly ownerId: string,
    private readonly tab: Window,
    private readonly calls: VmIdeCalls,
    private readonly onEnd: (messageKey: string | null) => void,
    /** Whether the page still shows this owner; it sees every answer. */
    private readonly isCurrent: (answer?: IdeSessionStatus | null) => boolean = () => true,
  ) {
    window.addEventListener('pagehide', this.leave);
  }

  start(): void {
    this.calls.open().subscribe(answer => {
      const leaseId = answer?.access_lease_id ?? null;
      if (this.ended) {
        if (leaseId) this.calls.close(leaseId).subscribe();
        return;
      }
      this.leaseId = leaseId;
      this.receive(answer, () => {
        if (!leaseId || hasFailed(answer)) this.end('jobs.lifecycle.ideUnavailable');
      });
    });
  }

  /** Close the tab and its lease, unless the IDE has them already. */
  abandon(): void {
    this.end(null);
  }

  private tick(): void {
    if (this.tab.closed || !this.isCurrent()) this.end(null);
    else if (Date.now() >= this.until) this.end('jobs.lifecycle.wakeTimedOut');
    else if (!this.busy && this.leaseId) this.poll(this.leaseId);
  }

  private poll(leaseId: string): void {
    this.busy = true;
    this.calls.status(leaseId).subscribe(answer => this.receive(answer, () => {
      if (!hasFailed(answer)) {
        this.failedPolls = 0;
        // Again after a start that was not ready in time: starting twice does
        // no harm, and only a start renews the lease.
        if (answer?.requires_activation) this.startGuestIde(leaseId);
      } else if (++this.failedPolls >= FAILED_POLLS) {
        this.end('jobs.lifecycle.ideUnavailable');
      }
    }));
  }

  private startGuestIde(leaseId: string): void {
    this.busy = true;
    this.calls.start(leaseId).subscribe(answer => {
      const refused = hasFailed(answer) || answer?.access_lease_id !== leaseId;
      this.receive(refused ? null : answer, () => {
        if (refused) this.end('jobs.lifecycle.ideUnavailable');
      });
    });
  }

  private receive(answer: IdeSessionStatus | null, otherwise: () => void): void {
    this.busy = false;
    if (this.ended) return;
    if (this.tab.closed || !this.isCurrent(answer)) {
      this.end(null);
    } else if (answer?.status === 'active' && answer.code_server_url) {
      this.stop();
      this.tab.location.href = answer.code_server_url;
      this.onEnd(null);
    } else {
      otherwise();
    }
  }

  private end(messageKey: string | null): void {
    if (this.ended) return;
    this.stop();
    if (!this.tab.closed) this.tab.close();
    if (this.leaseId) this.calls.close(this.leaseId).subscribe();
    this.onEnd(messageKey);
  }

  private stop(): void {
    this.ended = true;
    clearInterval(this.timer);
    window.removeEventListener('pagehide', this.leave);
  }
}
