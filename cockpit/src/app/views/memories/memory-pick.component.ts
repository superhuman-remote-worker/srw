import {
  ChangeDetectionStrategy, Component, Injector, Signal, computed, effect, input, linkedSignal, signal, untracked,
} from '@angular/core';
import {RouterLink} from '@angular/router';
import {TranslocoPipe} from '@jsverse/transloco';
import type {WorkMemory} from '../../core/models/api.model';
import {ErrorMessageService} from '../../core/services/error-message.service';
import {ProjectMemories, ProjectMemoriesService} from '../../core/services/project-memories.service';
import {AppIconComponent} from '../../ui/icon';
import {memoryReasonKey} from './memory-note.component';
import {NewMemory, NewMemoryComponent} from './new-memory.component';

/** What the row does: `choose` where work is started, `session` in a running
 *  one (fixed for its life), `officer` on one of an officer's automations
 *  (both halves have the memory that is set on the officer). */
export type MemoryPickMode = 'choose' | 'session' | 'officer';

/** What a pick reads of the form it stands in. */
export interface MemoryPickHost {
  /** The project whose memories are offered; null = none on offer. */
  project: Signal<string | null>;
  mode: Signal<MemoryPickMode>;
  /** The memory the work has already: what an automation was saved with, or
   *  what a running session or an officer has. */
  initial: Signal<WorkMemory | null>;
  /** The form's context: another one forgets the pick. */
  context: Signal<string>;
  changed: () => void;
}

const NEW = 'new';

/**
 * Who work is started as: one of the project's memories, or nobody in
 * particular (the default, which sends nothing). The list of connectors holds
 * it, beside its other choices, and asks it at submit; `app-memory-pick`
 * draws it.
 */
export class MemoryPick {
  /** The project's memories, for the project they were read for. */
  private readonly answer = signal<{project: string; list: ProjectMemories | null; error: string} | null>(null);
  /** Which form a pick belongs to: another project, another automation. */
  private readonly scope = computed(() => `${this.host.context()}|${this.host.initial()?.id ?? ''}`);
  /** The memory that would be sent; null = nobody in particular. */
  readonly picked = linkedSignal<string, {id: string; name: string} | null>({
    source: () => this.scope(),
    computation: () => untracked(() => this.host.initial()),
  });
  /** Whether a new one is being named. */
  readonly naming = linkedSignal<string, boolean>({source: () => this.scope(), computation: () => false});
  readonly fresh: NewMemory;

  readonly mode = computed(() => this.host.mode());
  readonly project = computed(() => this.host.project());
  readonly initial = computed(() => this.host.initial());
  private readonly current = computed(() => {
    const answer = this.answer();
    return answer && answer.project === this.project() ? answer : null;
  });
  readonly list = computed(() => this.current()?.list ?? null);
  readonly error = computed(() => this.current()?.error ?? '');
  /** The names on offer, and the picked one when the list lacks it (it was
   *  deleted, or is not read yet): a select must hold its own value. */
  readonly options = computed(() => {
    const rows = (this.list()?.memories ?? []).map(({id, name}) => ({id, name}));
    const picked = this.picked();
    return picked && !rows.some((row) => row.id === picked.id) ? [picked, ...rows] : rows;
  });
  /** The initial memory was deleted. */
  isDeleted(id: string): boolean {
    const initial = this.initial();
    return initial?.id === id && initial.deleted;
  }
  readonly canCreate = computed(() => this.list()?.permissions.create === true);
  /** Why nobody can be picked here, as a translation key; null when there is
   *  a choice. */
  readonly closedKey = computed<string | null>(() => {
    const list = this.list();
    if (!list || this.canCreate() || this.options().length > 0) return null;
    return list.available ? 'memoryPick.noneYet' : memoryReasonKey(list.reason, false);
  });

  constructor(
    private readonly injector: Injector,
    private readonly host: MemoryPickHost,
  ) {
    this.fresh = new NewMemory(injector);
    effect(() => {
      const project = this.mode() === 'choose' ? this.project() : null;
      untracked(() => {
        if (project) this.load();
      });
    }, {injector});
  }

  load(): void {
    const project = this.project();
    if (!project) return;
    this.injector.get(ProjectMemoriesService).list(project).subscribe({
      next: (list) => this.settle(project, list, ''),
      error: (err) =>
        this.settle(project, null, this.injector.get(ErrorMessageService).translate(err, 'memoryPick.failed')),
    });
  }

  private settle(project: string, list: ProjectMemories | null, error: string): void {
    if (project !== this.project()) return;
    this.answer.set({project, list, error});
  }

  /** The select's value: '' for nobody, an ID, or the wish for a new one. */
  readonly value = computed(() => (this.naming() ? NEW : (this.picked()?.id ?? '')));

  choose(value: string): void {
    if (this.mode() !== 'choose') return;
    if (value === NEW) {
      this.fresh.type('');
      this.naming.set(true);
      return;
    }
    this.take(this.options().find((row) => row.id === value) ?? null);
  }

  /** Pick this one, made just now or offered for a taken name. */
  take(memory: {id: string; name: string} | null, project = this.project()): void {
    // An answer that comes after the project was changed.
    if (project !== this.project()) return;
    this.naming.set(false);
    this.picked.set(memory && {id: memory.id, name: memory.name});
    this.host.changed();
  }

  /** A new one was made: it is picked, and stands in the list from now on. */
  made(memory: {id: string; name: string; project_id: string}): void {
    this.take(memory, memory.project_id);
    this.load();
  }

  stopNaming(): void {
    this.naming.set(false);
  }

  /** The select says "New…", and no new one is made: starting now would
   *  start as somebody else than the form shows, for good. */
  readonly unfinished = computed(() => this.naming());

  /** Whether the pick differs from what the work has already. */
  readonly changed = computed(() => (this.picked()?.id ?? null) !== (this.initial()?.id ?? null));

  reset(): void {
    this.naming.set(false);
    this.picked.set(this.initial());
  }
}

/** The memory row in the list of connectors. */
@Component({
  selector: 'app-memory-pick',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [RouterLink, TranslocoPipe, AppIconComponent, NewMemoryComponent],
  template: `
    @let memory = pick().picked();
    @let initial = pick().initial();
    <div class="row" [class.selected]="pick().mode() === 'choose' ? memory && !pick().naming() : initial && !initial.deleted" data-testid="memory-pick">
      <app-icon size="md" class="icon">psychology</app-icon>
      <span class="info">
        <span class="name">{{ 'memoryPick.title' | transloco }}</span>
        <span class="desc">{{ 'memoryPick.hint' | transloco }}</span>
      </span>
      @if (pick().mode() !== 'choose') {
        <span class="fixed" data-testid="memory-fixed">
          @if (initial) {
            {{ (initial.deleted ? 'memoryPick.deleted' : 'memoryPick.named') | transloco: {name: initial.name} }}
          } @else {
            {{ 'memoryPick.nobody' | transloco }}
          }
        </span>
      } @else {
        <select
          data-testid="memory-select"
          [disabled]="disabled() || !pick().list() || pick().closedKey() !== null"
          [attr.aria-label]="'memoryPick.title' | transloco"
          (change)="pick().choose($any($event.target).value)"
        >
          <option value="" [selected]="pick().value() === ''">{{ 'memoryPick.nobody' | transloco }}</option>
          @for (option of pick().options(); track option.id) {
            <option [value]="option.id" [selected]="pick().value() === option.id">
              {{ (pick().isDeleted(option.id) ? 'memoryPick.deleted' : 'memoryPick.named') | transloco: {name: option.name} }}
            </option>
          }
          @if (pick().canCreate()) {
            <option value="new" [selected]="pick().value() === 'new'">{{ 'memoryPick.new' | transloco }}</option>
          }
        </select>
      }
    </div>
    @switch (pick().mode()) {
      @case ('session') {
        <p class="note">{{ (initial?.deleted ? 'memoryPick.sessionDeleted' : 'memoryPick.sessionFixed') | transloco }}</p>
      }
      @case ('officer') {
        <p class="note" data-testid="memory-of-officer">
          {{ 'memoryPick.officer' | transloco }}
          @if (pick().project(); as project) {
            <a [routerLink]="['/projects', project]" [queryParams]="{tab: 'officers'}">{{ 'memoryPick.toOfficers' | transloco }}</a>
          }
        </p>
      }
      @default {
        @if (pick().naming() && pick().project(); as project) {
          <app-new-memory class="note" [form]="pick().fresh" [projectId]="project"
            takenKey="projectMemories.new.useTaken"
            (made)="pick().made($event)" (existing)="pick().take($event)" (cancelled)="pick().stopNaming()" />
        }
        @if (pick().error(); as message) {
          <p class="note error" role="alert">
            {{ message }}
            <button type="button" (click)="pick().load()">{{ 'agentSettings.datasources.retry' | transloco }}</button>
          </p>
        } @else if (pick().closedKey(); as key) {
          <p class="note" data-testid="memory-closed">
            @if (pick().list()?.available) {
              {{ key | transloco }}
            } @else {
              {{ 'settings.memory.unavailable' | transloco: {reason: (key | transloco)} }}
            }
          </p>
        } @else if (memory && !pick().naming() && !pick().isDeleted(memory.id)) {
          @if (pick().list()?.shared) {
            <p class="note" data-testid="memory-shared">{{ 'memoryPick.shared' | transloco: {name: memory.name} }}</p>
          }
          @if (pick().list()?.permissions?.write === false) {
            <p class="note" data-testid="memory-read-only">{{ 'memoryPick.readOnly' | transloco }}</p>
          }
        }
      }
    }
  `,
  styles: [`
    :host { display: block; min-width: 0; }
    .row {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      gap: 4px 10px;
      padding: 8px 10px;
      border-radius: var(--radius-control);
    }
    .row.selected { background: color-mix(in srgb, var(--accent-color) 20%, transparent); }
    .icon { flex-shrink: 0; color: var(--accent-color); }
    .info { display: flex; flex-direction: column; gap: 1px; flex: 1 1 8rem; min-width: 0; }
    .name { font-size: 13px; font-weight: 500; color: var(--text-primary); }
    .desc { font-size: 11px; color: var(--text-muted); }
    .fixed { max-width: 100%; font-size: 13px; font-weight: 600; color: var(--text-primary); overflow-wrap: anywhere; }
    select {
      flex: 0 1 auto;
      min-width: 0;
      max-width: min(20rem, 100%);
      min-height: 32px;
      padding: 2px 6px;
      border: 1px solid var(--border-color);
      border-radius: var(--radius-control);
      background: var(--surface-0);
      color: var(--text-primary);
      font: inherit;
      font-size: 13px;
      text-overflow: ellipsis;
    }
    select:focus-visible { outline: none; border-color: var(--accent-color); box-shadow: 0 0 0 3px var(--ring); }
    select:disabled { opacity: 0.7; cursor: not-allowed; }
    .note {
      display: block;
      margin: 0;
      padding: 2px 10px 8px 38px;
      font-size: 12px;
      line-height: 1.45;
      color: var(--text-secondary);
      overflow-wrap: anywhere;
    }
    .note.error { color: var(--danger); }
    .note a { color: var(--accent-color); text-underline-offset: 0.2em; }
    .note button {
      padding: 0;
      border: 0;
      background: none;
      color: var(--accent-color);
      font: inherit;
      font-weight: 600;
      cursor: pointer;
    }
    @media (max-width: 768px) {
      select { flex: 1 1 100%; max-width: 100%; }
      .note { padding-inline-start: 10px; }
    }
  `],
})
export class MemoryPickComponent {
  readonly pick = input.required<MemoryPick>();
  readonly disabled = input(false);
}
