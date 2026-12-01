import {
  DestroyRef,
  Directive,
  ElementRef,
  HostListener,
  Injector,
  Signal,
  afterNextRender,
  effect,
  inject,
  input,
} from '@angular/core';
import type { LiveEdge, LiveEndProbe } from '../../../core/services/keyset-trace';

/**
 * What the directive needs from a list's data source. AuditTraceService and
 * ChatTraceService both are one.
 */
export interface LiveEndSource {
  readonly rows: Signal<readonly unknown[]>;
  /** The edge new rows arrive at. */
  readonly liveEdge: Signal<LiveEdge>;
  setLiveEndProbe(probe: LiveEndProbe | null): void;
  /** The reader is at the live end: show what was held back, clear the count. */
  showNew(): void;
}

/** Within this many pixels of the edge the reader counts as being at it. */
const AT_END_PX = 32;

/**
 * Put on the scrolling element of a list that follows a running job:
 *
 *     <div class="list" [appLiveEnd]="trace" #live="liveEnd"> ... </div>
 *     <app-new-rows-pill ... (clicked)="live.jump()" />
 *
 * It answers the source's question "is the reader at the live end?" from the
 * scroll position. If they are, the list stays pinned to that edge when new
 * rows render, like a log that is being followed. If they scrolled away,
 * nothing here moves the list: the source keeps the new rows out of the
 * reader's way and counts them, and {@link jump} (the "N new" pill) takes the
 * reader to them.
 */
@Directive({
  selector: '[appLiveEnd]',
  standalone: true,
  exportAs: 'liveEnd',
})
export class LiveEndDirective {
  /**
   * The list's data source. Not `input.required`: the effects below run once
   * before the first binding, when a required input has no value to read.
   */
  readonly source = input<LiveEndSource | null>(null, { alias: 'appLiveEnd' });

  private readonly el: HTMLElement = inject(ElementRef<HTMLElement>).nativeElement;
  private readonly injector = inject(Injector);

  /**
   * The reader was at the live end when last looked at: pin the list to that
   * edge after the next render of its rows.
   */
  private pinNext = false;

  private readonly probe: LiveEndProbe = () => {
    this.pinNext = this.atLiveEnd();
    return this.pinNext;
  };

  constructor() {
    let registered: LiveEndSource | null = null;
    effect(() => {
      const source = this.source();
      if (registered && registered !== source) registered.setLiveEndProbe(null);
      registered = source;
      source?.setLiveEndProbe(this.probe);
    });
    inject(DestroyRef).onDestroy(() => registered?.setLiveEndProbe(null));

    effect(() => {
      this.source()?.rows();
      if (!this.pinNext) return;
      afterNextRender(
        () => {
          if (this.pinNext) this.scrollToLiveEnd();
        },
        { injector: this.injector },
      );
    });
  }

  /** Scrolling back to the live end shows what waited there. */
  @HostListener('scroll')
  onScroll(): void {
    if (this.atLiveEnd()) this.reveal();
    else this.pinNext = false;
  }

  /** Take the reader to the live end and show the new rows (the pill). */
  jump(): void {
    this.reveal();
    this.scrollToLiveEnd();
  }

  private reveal(): void {
    // Held rows render above the reader in a newest-first list; keep the
    // list pinned so they land in view instead of pushing it down.
    this.pinNext = true;
    this.source()?.showNew();
  }

  private atLiveEnd(): boolean {
    const el = this.el;
    return this.liveEdge() === 'top'
      ? el.scrollTop <= AT_END_PX
      : el.scrollHeight - el.scrollTop - el.clientHeight <= AT_END_PX;
  }

  private scrollToLiveEnd(): void {
    const el = this.el;
    el.scrollTop = this.liveEdge() === 'top' ? 0 : el.scrollHeight;
  }

  private liveEdge(): LiveEdge {
    return this.source()?.liveEdge() ?? 'bottom';
  }
}
