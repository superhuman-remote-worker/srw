import {JsonPipe} from '@angular/common';
import {
  afterNextRender, ChangeDetectionStrategy, Component, computed, DestroyRef, ElementRef,
  inject, Injector, input, output, signal,
} from '@angular/core';
import {takeUntilDestroyed} from '@angular/core/rxjs-interop';
import {RouterLink} from '@angular/router';
import {TranslocoPipe, TranslocoService} from '@jsverse/transloco';
import {finalize} from 'rxjs';
import {Note, STATUSES} from '../../core/models/knowledge.model';
import {KnowledgeService} from '../../core/services/knowledge.service';
import {AppButtonComponent} from '../../ui/button';
import {AppIconComponent} from '../../ui/icon';
import {AppMenuComponent, AppMenuItemComponent, AppMenuTriggerDirective} from '../../ui/menu';
import {AppSelectComponent} from '../../ui/select';
import {KnowledgeDatePipe} from './knowledge-date.pipe';
import {KnowledgeBodyComponent} from './knowledge-body.component';
import {message} from './knowledge-error';
import {KnowledgeHistoryComponent} from './knowledge-history.component';
import {KnowledgeMoveComponent} from './knowledge-move.component';

@Component({
  selector: 'app-knowledge-note',
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [KnowledgeDatePipe, JsonPipe, RouterLink, TranslocoPipe, AppButtonComponent, AppIconComponent,
    AppMenuComponent, AppMenuItemComponent, AppMenuTriggerDirective, AppSelectComponent,
    KnowledgeBodyComponent, KnowledgeHistoryComponent, KnowledgeMoveComponent],
  styleUrl: './knowledge.scss',
  styles: `
    .status { max-width: 11rem; }
    .intro { gap: .625rem; }
    .location { text-align: end; }
    .location time { display: block; }
    @media (max-width: 620px) { .location { flex-basis: 100%; text-align: start; } }
    .intro p { max-width: 76ch; }
    h2 { font-size: clamp(1.25rem, 2.4vw, 1.625rem); }
    table { text-align: left; width: 100%; table-layout: fixed; font-size: .8125rem; }
    th, td { padding: .375rem; border-bottom: 1px solid var(--border-color); vertical-align: top; }
    th { width: 32%; }
    .links { border-top: 1px solid var(--border-color); padding-top: 1rem; }
    @media (max-width: 620px) { .pair { grid-template-columns: minmax(0, 1fr); } }
  `,
  template: `
    @let n = note();
    <div class="stack">
      <div class="row">
        <a [routerLink]="['/projects', n.kb_id]" [queryParams]="{tab:'knowledge'}">{{ 'knowledge.back' | transloco }}</a>
        <div class="row end">
          @if (n.access.can_edit) {
            <app-button class="edit" [disabled]="busy()" (clicked)="edit.emit()">{{ 'knowledge.edit' | transloco }}</app-button>
          }
          <app-button variant="secondary" [disabled]="busy()" (clicked)="history.set(!history())">{{ 'knowledge.history' | transloco }}</app-button>
          @if (n.access.can_edit || n.access.can_delete) {
            <app-button class="actions" variant="secondary" [ariaLabel]="'knowledge.actions' | transloco"
              [disabled]="busy()" [appMenuTrigger]="actions" menuPlacement="bottom-end">
              <app-icon>more_horiz</app-icon>
            </app-button>
            <app-menu #actions>
              @if (n.access.can_edit) {
                <app-menu-item (activated)="moving.set(true)">{{ 'knowledge.move' | transloco }}</app-menu-item>
              }
              @if (n.access.can_delete) {
                <app-menu-item tone="danger" (activated)="remove()">{{ 'knowledge.delete' | transloco }}</app-menu-item>
              }
            </app-menu>
          }
        </div>
      </div>
      @if (error()) { <p class="error" role="alert">{{ error() }}</p> }
      <article class="panel stack">
        <div class="stack intro">
          <div class="row">
            <span class="kind">{{ 'knowledge.types.' + n.type | transloco }}</span>
            @if (n.access.can_edit) {
              <app-select class="status" size="sm" [value]="status() ?? n.status" [disabled]="busy()"
                [ariaLabel]="'knowledge.status' | transloco" (changed)="changeStatus($event)">
                @for (s of statuses; track s) { <option [value]="s">{{ 'knowledge.statuses.' + s | transloco }}</option> }
              </app-select>
            } @else { <span class="quiet">{{ 'knowledge.statuses.' + n.status | transloco }}</span> }
            <div class="location quiet end">
              <time>{{ 'knowledge.changed' | transloco }} {{ n.modified_at | knowledgeDate }}</time>
              {{ n.path }}
            </div>
          </div>
          @if (n.index?.text === 'pending') {
            <p class="quiet" role="status">{{ 'knowledge.indexPending' | transloco }}</p>
          }
          <h2 tabindex="-1">{{ n.title }}</h2>
          @if (n.description) { <p>{{ n.description }}</p> }
          @if (n.tags.length) {
            <div class="row">@for (tag of n.tags; track $index) { <span class="tag">{{ tag }}</span> }</div>
          }
          @if (extra().length) {
            <details>
              <summary class="quiet">{{ 'knowledge.fields' | transloco }}</summary>
              <table class="app-table">
                @for (field of extra(); track field[0]) {
                  <tr><th scope="row">{{ field[0] }}</th>
                    <td>{{ typeof field[1] === 'string' ? field[1] : (field[1] | json) }}</td></tr>
                }
              </table>
            </details>
          }
        </div>
        <app-knowledge-body [project]="n.kb_id" [note]="n" [filesSupported]="filesSupported()" />
        @if (n.links?.incoming?.length || n.links?.outgoing?.length) {
          <div class="pair links">
            @for (side of directions; track side) {
              @if (n.links?.[side]?.length) {
                <div>
                  <h3>{{ 'knowledge.' + side | transloco }}</h3>
                  @for (link of n.links?.[side]; track link.id) {
                    <div><a [routerLink]="['/projects', n.kb_id]" [queryParams]="{tab:'knowledge', note:link.id}">
                      {{ link.title || link.id }}
                    </a></div>
                  }
                </div>
              }
            }
          </div>
        }
      </article>
      @if (history()) {
        <app-knowledge-history [note]="n" [writing]="busy()" (restoring)="restoring($event)"
          (changed)="changed.emit($event)" (reload)="reload.emit()" />
      }
      @if (moving()) { <app-knowledge-move [note]="n" (cancelled)="closeMove()" (moved)="closeMove(); changed.emit($event)" /> }
    </div>
  `,
})
export class KnowledgeNoteComponent {
  private readonly host = inject<ElementRef<HTMLElement>>(ElementRef);
  private readonly injector = inject(Injector);
  private readonly api = inject(KnowledgeService);
  private readonly i18n = inject(TranslocoService);
  private readonly destroyRef = inject(DestroyRef);
  private stopWatching?: () => void;
  readonly note = input.required<Note>();
  readonly filesSupported = input(true);
  readonly changed = output<Note>();
  readonly edit = output<void>();
  readonly reload = output<void>();
  readonly deleted = output<void>();
  readonly error = signal('');
  readonly busy = signal(false);
  readonly status = signal<string | null>(null);
  readonly moving = signal(false);
  readonly history = signal(false);
  readonly statuses = STATUSES;
  readonly directions = ['incoming', 'outgoing'] as const;
  readonly extra = computed(() => Object.entries(this.note().properties ?? {}).filter(
    ([key, value]) => !['title', 'tags', 'description'].includes(key) &&
      !(key === 'type' && value === this.note().type) && !(key === 'status' && value === this.note().status)));

  constructor() {
    this.destroyRef.onDestroy(() => this.stopWatching?.());
  }

  restoring(active: boolean) {
    this.busy.set(active);
    if (active) this.rememberScroll();
  }

  // Pictures, history and link lists can resize the page after the write.
  private rememberScroll() {
    this.stopWatching?.();
    const host = this.host.nativeElement;
    const page = host.closest('app-project-detail-page');
    if (!page) return;
    const top = page.scrollTop;
    const events = new AbortController();
    const observer = new ResizeObserver(() => { page.scrollTop = top; });
    const stop = () => {
      observer.disconnect();
      events.abort();
      this.stopWatching = undefined;
    };
    for (const event of ['pointerdown', 'wheel', 'touchstart', 'keydown']) {
      page.addEventListener(event, stop, {capture: true, signal: events.signal});
    }
    observer.observe(host);
    this.stopWatching = stop;
  }

  closeMove() {
    this.moving.set(false);
    afterNextRender(() => this.host.nativeElement.querySelector<HTMLElement>('.actions button')?.focus(),
      {injector: this.injector});
  }

  changeStatus(status: string | null) {
    const n = this.note();
    if (!status || this.busy() || status === n.status) return;
    const select = this.host.nativeElement.querySelector<HTMLElement>('.status select:focus');
    this.rememberScroll();
    this.status.set(status);
    this.busy.set(true);
    this.error.set('');
    this.api.save(n.kb_id, n.id, {status}).pipe(takeUntilDestroyed(this.destroyRef),
      finalize(() => {
        this.busy.set(false);
        this.status.set(null);
        if (select && !this.destroyRef.destroyed) afterNextRender(() => {
          if (document.activeElement === document.body) select.focus({preventScroll: true});
        }, {injector: this.injector});
      })).subscribe({
      next: note => {
        if (note.deleted) this.error.set(this.i18n.translate('knowledge.savedThenDeleted'));
        else this.changed.emit(note);
      },
      error: err => this.error.set(message(err, this.i18n)),
    });
  }

  remove() {
    const n = this.note();
    if (this.busy() || !window.confirm(this.i18n.translate(
      n.access.can_edit ? 'knowledge.deleteConfirm' : 'knowledge.deleteOnly', {title: n.title}))) return;
    this.busy.set(true);
    this.error.set('');
    this.api.delete(n.kb_id, n).pipe(takeUntilDestroyed(this.destroyRef), finalize(() => this.busy.set(false))).subscribe({
      next: () => this.deleted.emit(),
      error: err => this.error.set(message(err, this.i18n)),
    });
  }
}
