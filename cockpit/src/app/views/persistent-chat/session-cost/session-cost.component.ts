import {ChangeDetectionStrategy, Component, computed, DestroyRef, effect, inject, signal, untracked} from '@angular/core';
import {RouterLink} from '@angular/router';
import {TranslocoPipe} from '@jsverse/transloco';
import {AdminUsageService, type UsageReading} from '../../../core/services/admin-usage.service';
import {PersistentChatService} from '../../../core/services/persistent-chat.service';

/** A call is in the ledger up to three minutes after it ran (the job panel's
 *  figures lag the same way), so a finished turn is read again after that. */
const LEDGER_LAG_MS = 180_000;

/** What the chip shows: an amount, or why there is none. "No price known" and
 *  "nothing recorded yet" are never a zero. */
export interface SessionCostView {
  amount: number | null;
  /** Some of the calls have no price: the real cost is higher. */
  isFloor: boolean;
  /** The workspace's own time was measured and has no price here. */
  workspaceUnpriced: boolean;
  reasonKey: string | null;
}

export function sessionCostView(reading: UsageReading | null): SessionCostView {
  const none = (reasonKey: string): SessionCostView =>
    ({amount: null, isFloor: false, workspaceUnpriced: false, reasonKey});
  if (!reading) return none('chat.cost.failed');
  if (!reading.available) return none('chat.cost.meteringOff');
  // An older server and a failed read answer no `cost`; their total says 0
  // for "not priced" too, so it is not shown.
  if (!reading.cost) return none('chat.cost.failed');
  const unpriced = (compute: boolean) => reading.by_category.some((r) =>
    (r.category === 'compute') === compute && (r.priced_events ?? 0) < r.events);
  if (reading.cost.usd === null) {
    return none(unpriced(false) ? 'chat.cost.noPrice' : 'chat.cost.nothingYet');
  }
  return {amount: reading.cost.usd, isFloor: unpriced(false), workspaceUnpriced: unpriced(true), reasonKey: null};
}

/** Two decimals, and four while the whole amount is under a cent. */
export function sessionCostText(amount: number): string {
  if (amount > 0 && amount < 0.0001) return '<$0.0001';
  return `$${amount.toFixed(amount > 0 && amount < 0.01 ? 4 : 2)}`;
}

/**
 * What this Session has cost so far, in the strip with its tokens. Pressing it
 * says what the figure covers, or why there is none.
 */
@Component({
  selector: 'app-session-cost',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [RouterLink, TranslocoPipe],
  styleUrl: './session-cost.component.scss',
  template: `
    @if (view(); as v) {
      <button type="button" class="cost" data-testid="session-cost" [attr.aria-expanded]="open()"
              aria-controls="session-cost-detail" (click)="open.set(!open())">
        <span class="cost__label">{{ 'chat.cost.label' | transloco }}</span>
        <span class="cost__value">{{ v.amount === null ? '–' : text(v.amount) }}@if (v.isFloor) {+}</span>
      </button>
      @if (open()) {
        <p class="cost__detail" id="session-cost-detail" role="status">
          @if (v.reasonKey; as reason) {
            {{ reason | transloco }}
          } @else {
            {{ 'chat.cost.covers' | transloco }}
            @if (v.isFloor) { {{ 'chat.cost.floor' | transloco }} }
            @if (v.workspaceUnpriced) { {{ 'chat.cost.workspaceUnpriced' | transloco }} }
          }
          <a routerLink="/settings/usage">{{ 'chat.cost.allUsage' | transloco }}</a>
        </p>
      }
    }
  `,
})
export class SessionCostComponent {
  private readonly chat = inject(PersistentChatService);
  private readonly usage = inject(AdminUsageService);
  protected readonly text = sessionCostText;

  protected readonly open = signal(false);
  /** undefined: not answered yet, and nothing is shown. */
  private readonly reading = signal<UsageReading | null | undefined>(undefined);
  protected readonly view = computed(() => {
    const reading = this.reading();
    return reading === undefined ? null : sessionCostView(reading);
  });

  private forThread: string | null = null;
  private lagTimer: ReturnType<typeof setTimeout> | null = null;

  constructor() {
    inject(DestroyRef).onDestroy(() => this.clearLagTimer());
    // The Session opened, a turn started or ended: read what is there now, and
    // once more when a turn that ran meanwhile is in the ledger.
    effect(() => {
      const thread = this.chat.isDraftSession() ? null : this.chat.threadId();
      this.chat.isStreaming();
      untracked(() => this.follow(thread));
    });
  }

  private follow(thread: string | null): void {
    this.clearLagTimer();
    if (thread !== this.forThread) {
      this.forThread = thread;
      this.reading.set(undefined);
      this.open.set(false);
    }
    if (!thread) return;
    this.read(thread);
    this.lagTimer = setTimeout(() => this.read(thread), LEDGER_LAG_MS);
  }

  private read(thread: string): void {
    this.usage.sessionUsage(thread).subscribe((reading) => {
      if (thread !== this.forThread) return;
      // A failed re-read keeps the figure that is there.
      if (reading === null && this.reading()) return;
      this.reading.set(reading);
    });
  }

  private clearLagTimer(): void {
    if (this.lagTimer) clearTimeout(this.lagTimer);
    this.lagTimer = null;
  }
}
