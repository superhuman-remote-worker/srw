import {
  ChangeDetectionStrategy,
  Component,
  ElementRef,
  afterRenderEffect,
  computed,
  inject,
  input,
  linkedSignal,
  signal,
  viewChild,
} from '@angular/core';
import {NgTemplateOutlet} from '@angular/common';
import {TranslocoPipe, TranslocoService} from '@jsverse/transloco';
import {AppIconComponent} from '../../ui/icon';
import {AppIconButtonComponent} from '../../ui/icon-button';
import {DeskItem, downloadName, itemFacts, leadItem} from './job-result-presentation';
import {JobResultContentService} from './job-result-content.service';
import {JobResultViewComponent} from './job-result-view.component';

/** Larger pictures wait until someone opens them; there are no server thumbnails yet. */
const THUMBNAIL_LIMIT_BYTES = 3_000_000;

/**
 * The work itself: everything the job handed in on the left, the selected
 * piece at full size on the right. A deliverable that is missing has its row
 * like any other, so it cannot be overlooked.
 */
@Component({
  selector: 'app-job-result-desk',
  standalone: true,
  imports: [
    NgTemplateOutlet,
    TranslocoPipe,
    AppIconComponent,
    AppIconButtonComponent,
    JobResultViewComponent,
  ],
  changeDetection: ChangeDetectionStrategy.OnPush,
  template: `
    <section class="desk" [class.desk--single]="items().length === 1" [attr.data-preview]="selected()?.preview" [attr.aria-label]="'jobResult.desk.label' | transloco" (keydown)="onKey($event)">
      @if (items().length > 1) {
        <nav #list class="list" [attr.aria-label]="'jobResult.desk.list' | transloco">
          @for (group of groups(); track group.key) {
            <div class="group" [attr.data-group]="group.key">
              <h2 class="group-title">{{ 'jobResult.desk.' + group.key | transloco }}<span class="group-count">{{ group.items.length }}</span></h2>
              <ul>
                @for (item of group.items; track item.id) {
                  <li>
                    <button type="button" class="row" [attr.data-item]="item.id" [attr.data-state]="item.state" [attr.aria-current]="item.id === selected()?.id ? 'true' : null" [title]="item.path || item.name" (click)="select(item.id)">
                      @if (thumbnail(item); as url) {
                        <img class="thumb" [src]="url" alt="" />
                      } @else {
                        <span class="thumb thumb--icon"><app-icon size="sm">{{ item.icon }}</app-icon></span>
                      }
                      <span class="row-text">
                        <span class="row-name">{{ item.name }}</span>
                        @if (item.state !== 'ok') {
                          <span class="row-state">{{ 'jobResult.state.' + item.state | transloco }}</span>
                        }
                      </span>
                    </button>
                  </li>
                }
              </ul>
            </div>
          }
        </nav>
      }
      @if (selected(); as item) {
        <div class="viewer">
          <ng-container *ngTemplateOutlet="bar; context: {$implicit: item, full: false}" />
          <div class="stage"><app-job-result-view [item]="item" (download)="download(item)" (expand)="openFull()" /></div>
        </div>
      }
    </section>

    <dialog #full class="full" [attr.aria-label]="selected()?.name" (keydown)="onKey($event)" (close)="fullOpen.set(false)">
      @if (fullOpen() && selected(); as item) {
        <ng-container *ngTemplateOutlet="bar; context: {$implicit: item, full: true}" />
        <div class="stage"><app-job-result-view [item]="item" [expanded]="true" (download)="download(item)" /></div>
      }
    </dialog>

    <ng-template #bar let-item let-full="full">
      <div class="bar">
        <div class="bar-title">
          <span class="bar-name">{{ item.name }}</span>
          <span class="bar-facts">{{ facts(item) }}</span>
          @if (item.collected) {
            <span class="bar-facts">{{ 'jobResult.viewer.collected' | transloco }}</span>
          }
        </div>
        <div class="bar-actions">
          @if (items().length > 1) {
            <app-icon-button size="sm" [ariaLabel]="'jobResult.viewer.previous' | transloco" [tooltip]="'jobResult.viewer.previous' | transloco" (clicked)="step(-1)"><app-icon size="sm">chevron_left</app-icon></app-icon-button>
            <span class="bar-position">{{ 'jobResult.viewer.position' | transloco: {index: position(), count: items().length} }}</span>
            <app-icon-button size="sm" [ariaLabel]="'jobResult.viewer.next' | transloco" [tooltip]="'jobResult.viewer.next' | transloco" (clicked)="step(1)"><app-icon size="sm">chevron_right</app-icon></app-icon-button>
          }
          @if (item.downloadable) {
            <app-icon-button size="sm" [ariaLabel]="'jobResult.viewer.download' | transloco" [tooltip]="'jobResult.viewer.download' | transloco" (clicked)="download(item)"><app-icon size="sm">download</app-icon></app-icon-button>
          }
          @if (full) {
            <app-icon-button size="sm" [ariaLabel]="'jobResult.viewer.close' | transloco" [tooltip]="'jobResult.viewer.close' | transloco" (clicked)="closeFull()"><app-icon size="sm">close</app-icon></app-icon-button>
          } @else if (item.preview) {
            <app-icon-button size="sm" [ariaLabel]="'jobResult.viewer.expand' | transloco" [tooltip]="'jobResult.viewer.expand' | transloco" (clicked)="openFull()"><app-icon size="sm">open_in_full</app-icon></app-icon-button>
          }
        </div>
      </div>
    </ng-template>
  `,
  styles: `
    :host { display: block; min-width: 0; }

    .desk { display: grid; grid-template-columns: 264px minmax(0, 1fr); height: clamp(400px, 100vh - 330px, 760px); overflow: hidden; border: 1px solid var(--border-hairline); border-radius: var(--radius-surface); background: var(--panel-bg); }
    .desk--single { grid-template-columns: minmax(0, 1fr); }

    .list { min-height: 0; padding: 12px 8px; overflow-y: auto; border-right: 1px solid var(--border-hairline); }
    .list ul { margin: 0; padding: 0; list-style: none; }
    .group + .group { margin-top: 16px; }
    .group-title { display: flex; justify-content: space-between; margin: 0 8px 6px; color: var(--text-secondary); font-size: 0.8125rem; font-weight: 600; letter-spacing: 0; }
    .group-count { color: var(--text-muted); font-weight: 400; font-variant-numeric: tabular-nums; }

    .row { display: flex; align-items: center; gap: 10px; width: 100%; padding: 6px 8px; border: 0; border-radius: var(--radius-control); background: none; color: var(--text-primary); font: inherit; font-size: 0.8125rem; text-align: left; cursor: pointer; }
    .row:hover { background: var(--hover); }
    .row[aria-current] { background: color-mix(in srgb, var(--accent-color) 12%, transparent); }
    .row:focus-visible { outline: 2px solid var(--accent-color); outline-offset: -2px; }
    .thumb { flex: none; width: 48px; height: 34px; border-radius: var(--radius-tag); object-fit: cover; object-position: top; box-shadow: 0 0 0 1px var(--border-hairline); }
    .thumb--icon { display: grid; place-items: center; color: var(--text-muted); background: var(--surface-0); }
    .row-text { display: flex; flex-direction: column; min-width: 0; }
    .row-name { display: -webkit-box; overflow: hidden; line-height: 1.35; overflow-wrap: anywhere; -webkit-box-orient: vertical; -webkit-line-clamp: 2; }
    .row-state { color: var(--text-muted); font-size: 0.75rem; }
    .row[data-state='missing'] .row-state, .row[data-state='empty'] .row-state, .row[data-state='unreadable'] .row-state { color: var(--danger); font-weight: 600; }
    .row[data-state='missing'] .thumb, .row[data-state='empty'] .thumb { color: var(--danger); background: var(--danger-tint); box-shadow: none; }

    .viewer { display: flex; flex-direction: column; min-width: 0; min-height: 0; }
    .bar { display: flex; align-items: center; justify-content: space-between; gap: 12px; min-height: 44px; box-sizing: border-box; padding: 6px 8px 6px 16px; border-bottom: 1px solid var(--border-hairline); }
    .bar-title { display: flex; align-items: baseline; gap: 12px; min-width: 0; }
    .bar-name { overflow: hidden; color: var(--text-primary); font-size: 0.875rem; font-weight: 600; text-overflow: ellipsis; white-space: nowrap; }
    .bar-facts { flex: none; color: var(--text-muted); font-size: 0.8125rem; font-variant-numeric: tabular-nums; }
    .bar-actions { display: flex; flex: none; align-items: center; gap: 2px; }
    .bar-position { min-width: 48px; color: var(--text-muted); font-size: 0.8125rem; font-variant-numeric: tabular-nums; text-align: center; }
    .stage { flex: 1; min-height: 0; background: var(--app-bg); }

    .full { width: 100vw; max-width: none; height: 100dvh; max-height: none; box-sizing: border-box; padding: 0; border: 0; background: var(--panel-bg); color: var(--text-primary); }
    .full[open] { display: flex; flex-direction: column; }

    @container result (max-width: 760px) {
      .desk { grid-template-columns: minmax(0, 1fr); grid-template-rows: auto minmax(0, 1fr); height: auto; }
      .list { display: flex; gap: 16px; padding: 10px 12px; overflow: auto hidden; border-right: 0; border-bottom: 1px solid var(--border-hairline); }
      .group + .group { margin-top: 0; }
      .group-title { justify-content: flex-start; gap: 6px; margin: 0 0 6px; }
      .list ul { display: flex; gap: 6px; }
      .row { width: 188px; height: 100%; box-sizing: border-box; border: 1px solid var(--border-hairline); }
      .stage { flex: none; height: min(62vh, 540px); }
      .desk[data-preview='image'] .stage { height: auto; }
      .bar { padding-left: 12px; }
      .bar-title { flex: 1; flex-direction: column; gap: 0; overflow: hidden; }
      .bar-name { max-width: 100%; }
      .bar-position { display: none; }
    }
  `,
})
export class JobResultDeskComponent {
  readonly items = input.required<DeskItem[]>();

  private readonly contents = inject(JobResultContentService);
  private readonly transloco = inject(TranslocoService);
  private readonly fullDialog = viewChild<ElementRef<HTMLDialogElement>>('full');

  /** Kept across a silent reload as long as the item is still there. */
  private readonly selectedId = linkedSignal<DeskItem[], string | null>({
    source: this.items,
    computation: (items, previous) =>
      items.some((item) => item.id === previous?.value)
        ? previous!.value
        : (leadItem(items)?.id ?? null),
  });
  readonly selected = computed(
    () => this.items().find((item) => item.id === this.selectedId()) ?? null,
  );
  readonly position = computed(
    () => this.items().findIndex((item) => item.id === this.selectedId()) + 1,
  );
  readonly groups = computed(() =>
    [
      {key: 'deliverables', items: this.items().filter((item) => item.group === 'deliverable')},
      {key: 'evidence', items: this.items().filter((item) => item.group === 'evidence')},
    ].filter((group) => group.items.length > 0),
  );
  readonly fullOpen = signal(false);
  private readonly list = viewChild<ElementRef<HTMLElement>>('list');

  constructor() {
    // Keep the open item's row in sight. Only the list scrolls, never the page.
    afterRenderEffect(() => {
      const id = this.selectedId();
      const list = this.list()?.nativeElement;
      const row = id && list?.querySelector<HTMLElement>(`[data-item="${CSS.escape(id)}"]`);
      if (!row || !list) return;
      const outer = list.getBoundingClientRect();
      const inner = row.getBoundingClientRect();
      if (inner.left < outer.left || inner.right > outer.right) {
        list.scrollLeft += inner.left - outer.left - 12;
      }
      if (inner.top < outer.top || inner.bottom > outer.bottom) {
        list.scrollTop += inner.top - outer.top - 40;
      }
    });
  }

  select(id: string): void {
    this.selectedId.set(id);
  }

  step(by: number): void {
    const items = this.items();
    if (items.length < 2) return;
    const index = (this.position() - 1 + by + items.length) % items.length;
    this.selectedId.set(items[index].id);
  }

  facts(item: DeskItem): string {
    return itemFacts(item, this.transloco.getActiveLang());
  }

  thumbnail(item: DeskItem): string | null {
    if (item.preview !== 'image' || (item.byteSize ?? 0) > THUMBNAIL_LIMIT_BYTES) return null;
    const content = this.contents.get(item)();
    return content.state === 'ready' ? content.url : null;
  }

  onKey(event: KeyboardEvent): void {
    if (event.altKey || event.ctrlKey || event.metaKey || event.shiftKey) return;
    const target = event.target as HTMLElement;
    // A player and a scrolled document use the arrow keys themselves.
    if (target.closest('audio, video, pre')) return;
    if (event.key === 'ArrowRight') this.step(1);
    else if (event.key === 'ArrowLeft') this.step(-1);
    else return;
    event.preventDefault();
  }

  openFull(): void {
    this.fullOpen.set(true);
    this.fullDialog()?.nativeElement.showModal();
  }

  closeFull(): void {
    this.fullDialog()?.nativeElement.close();
  }

  download(item: DeskItem): void {
    const content = this.contents.get(item, true)();
    if (content.state === 'ready') {
      this.save(item, content.url);
      return;
    }
    this.contents.whenReady(item, (url) => this.save(item, url));
  }

  private save(item: DeskItem, url: string): void {
    const link = document.createElement('a');
    link.href = url;
    link.download = downloadName(item);
    link.click();
  }
}
