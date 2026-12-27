import {ChangeDetectionStrategy, Component, DestroyRef, Injector, computed, effect, inject, input, signal, untracked} from '@angular/core';
import {DatePipe} from '@angular/common';
import {takeUntilDestroyed} from '@angular/core/rxjs-interop';
import {Router, RouterLink} from '@angular/router';
import {TranslocoPipe} from '@jsverse/transloco';
import type {Observable} from 'rxjs';
import {ErrorMessageService} from '../../core/services/error-message.service';
import {
  MEMORY_NAME_LENGTH,
  ProjectMemories,
  ProjectMemoriesService,
  ProjectMemory,
  memoryLink,
} from '../../core/services/project-memories.service';
import {AppButtonComponent} from '../../ui/button';
import {AppConfirmNameDialogComponent} from '../../ui/confirm-name-dialog';
import {AppIconComponent} from '../../ui/icon';
import {AppInlineEditableTextComponent} from '../../ui/inline-editable-text';
import {MemoryNoteComponent, memoryReasonKey} from './memory-note.component';
import {MEMORY_SECTION_STYLES} from './memory-section.styles';
import {NewMemory, NewMemoryComponent} from './new-memory.component';

/**
 * A project's Memories tab: the list, and one memory opened from it
 * (`?tab=memories&memory=<id>`, the address other pages link to). What the
 * reader may do comes with the list. The text itself is the editor that a
 * person's own note uses too.
 */
@Component({
  selector: 'app-project-memories',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [
    DatePipe,
    RouterLink,
    TranslocoPipe,
    AppButtonComponent,
    AppConfirmNameDialogComponent,
    AppIconComponent,
    AppInlineEditableTextComponent,
    MemoryNoteComponent,
    NewMemoryComponent,
  ],
  template: `
    @if (error(); as message) {
      <div class="banner error" role="alert">
        <span>{{ message }}</span>
        @if (!list()) {
          <app-button size="sm" variant="secondary" (clicked)="load()">{{ 'agentSettings.datasources.retry' | transloco }}</app-button>
        }
      </div>
    }

    @if (list(); as all) {
      @if (memoryId(); as id) {
        <!-- One memory. -->
        <a class="back" [routerLink]="['/projects', projectId()]" [queryParams]="{tab: 'memories'}">
          <app-icon size="sm">arrow_back</app-icon>{{ 'projectMemories.all' | transloco }}
        </a>

        <header class="head">
          <h2 class="title">
            @if (all.permissions.manage && name()) {
              <app-inline-editable-text class="two-lines" [value]="name()" [clickToEdit]="true" [maxLength]="nameLength"
                [ariaLabel]="'common.rename' | transloco" (save)="rename(id, $event)" />
            } @else {
              {{ name() }}
            }
          </h2>
          <div class="actions">
            @if (all.permissions.create && name()) {
              <app-button size="sm" variant="secondary" data-action="copy" (clicked)="openForm(id)">
                {{ 'projectMemories.copy' | transloco }}
              </app-button>
            }
            @if (all.permissions.manage && name()) {
              <app-button size="sm" variant="danger" data-action="delete" [disabled]="busy() || inUse()"
                (clicked)="confirming.set(true)">
                {{ 'common.delete' | transloco }}
              </app-button>
            }
          </div>
        </header>
        @if (naming() && copyOf()) {
          <app-new-memory [form]="fresh" [projectId]="projectId()" [copyOf]="copyOf()"
            (made)="open($event)" (existing)="open($event)" (cancelled)="naming.set(false)" />
        }

        <div class="about">
          @if (users().officers.length || users().automations.length) {
            <p data-testid="memory-users">
              @if (users().officers.length) {
                {{ 'projectMemories.officers' | transloco: {names: users().officers.join(', ')} }}
              }
              @if (users().automations.length) {
                {{ 'projectMemories.automations' | transloco: {names: users().automations.join(', ')} }}
              }
              @if (all.permissions.manage) {
                {{ 'projectMemories.inUse' | transloco }}
              }
            </p>
          }
          <p>
            {{ (all.shared ? 'projectMemories.whoReads' : 'projectMemories.onlyYou') | transloco }}
            @if (note()?.vault_url; as url) {
              <a [href]="url" target="_blank" rel="noopener">{{ 'projectMemories.openRepository' | transloco }}</a>
            }
          </p>
          @if (note(); as n) { <p class="file">{{ n.source }}</p> }
        </div>

        @if (source(); as from) {
          <app-memory-note [source]="from" [name]="name()" [editable]="all.permissions.write" [(note)]="note" />
        }

        <app-confirm-name-dialog
          [(open)]="confirming"
          [title]="'projectMemories.delete.title' | transloco"
          [message]="'projectMemories.delete.message' | transloco: {name: name()}"
          [confirmLabel]="'common.delete' | transloco"
          [cancelLabel]="'common.cancel' | transloco"
          confirmVariant="danger"
          (confirmed)="remove(id)"
        />
      } @else {
        <!-- The list. -->
        <header class="head">
          <p class="intro">
            {{ 'projectMemories.intro' | transloco }}
            {{ (all.shared ? 'projectMemories.whoReads' : 'projectMemories.onlyYou') | transloco }}
          </p>
          @if (all.permissions.create && !naming()) {
            <app-button size="sm" variant="primary" data-action="new" (clicked)="openForm(null)">
              <app-icon size="sm">add</app-icon>{{ 'projectMemories.new.open' | transloco }}
            </app-button>
          }
        </header>
        @if (naming() && !copyOf()) {
          <app-new-memory [form]="fresh" [projectId]="projectId()"
            (made)="open($event)" (existing)="open($event)" (cancelled)="naming.set(false)" />
        }
        @if (!all.available) {
          <div class="banner" role="status" data-testid="memories-unavailable">
            {{ 'settings.memory.unavailable' | transloco: {reason: (reasonKey(all) | transloco)} }}
          </div>
        }
        @if (all.memories.length === 0) {
          <p class="empty">{{ 'projectMemories.empty' | transloco }}</p>
        } @else {
          <ul class="list">
            @for (memory of all.memories; track memory.id) {
              <li class="row" data-testid="memory-row">
                <a class="name" [routerLink]="['/projects', projectId()]" [queryParams]="{tab: 'memories', memory: memory.id}">{{ memory.name }}</a>
                <span class="facts">
                  <span>{{ 'projectMemories.lines' | transloco: {n: memory.used.lines} }}</span>
                  <span>{{ 'projectMemories.changed' | transloco: {date: (memory.updated_at | date: 'short')} }}</span>
                </span>
                @if (memory.officers.length || memory.automations.length) {
                  <span class="users">
                    @if (memory.officers.length) {
                      {{ 'projectMemories.officers' | transloco: {names: memory.officers.join(', ')} }}
                    }
                    @if (memory.automations.length) {
                      {{ 'projectMemories.automations' | transloco: {names: memory.automations.join(', ')} }}
                    }
                  </span>
                }
              </li>
            }
          </ul>
        }
      }
    } @else if (!error()) {
      <p class="empty" role="status">{{ 'projectMemories.loading' | transloco }}</p>
    }
  `,
  styles: [MEMORY_SECTION_STYLES, `
    :host { display: flex; flex-direction: column; gap: 16px; min-width: 0; }
    .head { display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between; gap: 8px 16px; }
    .title { flex: 1 1 14rem; min-width: 0; margin: 0; font-size: 1.25rem; overflow-wrap: anywhere; }
    .actions { display: flex; flex-wrap: wrap; gap: 8px; }
    .intro { flex: 1 1 18rem; margin: 0; max-width: 46rem; color: var(--text-secondary); font-size: 0.9rem; line-height: 1.5; }
    .back { display: inline-flex; align-items: center; gap: 4px; align-self: flex-start; color: var(--accent-color); font-size: 13px; text-decoration: none; }
    .back:hover { text-decoration: underline; }
    .about { color: var(--text-secondary); font-size: 0.9rem; line-height: 1.5; }
    .about p { margin: 0 0 4px; overflow-wrap: anywhere; }
    .about a { color: var(--accent-color); }
    .about .file { color: var(--text-muted); font-family: var(--font-mono, monospace); font-size: 0.8rem; }
    .list { list-style: none; margin: 0; padding: 0; border: 1px solid var(--border-hairline); border-radius: var(--radius-surface); background: var(--panel-bg); }
    .row { display: grid; grid-template-columns: minmax(0, 1fr) auto; gap: 4px 16px; padding: 12px 16px; align-items: baseline; }
    .row + .row { border-top: 1px solid var(--border-hairline); }
    .name { min-width: 0; color: var(--accent-color); font-weight: 600; text-decoration: none; overflow-wrap: anywhere; }
    .name:hover { text-decoration: underline; }
    .facts { display: flex; flex-wrap: wrap; gap: 4px 12px; color: var(--text-muted); font-size: 0.85rem; }
    .users { grid-column: 1 / -1; min-width: 0; color: var(--text-secondary); font-size: 0.85rem; overflow-wrap: anywhere; }
    .banner { display: flex; flex-wrap: wrap; align-items: center; gap: 12px; padding: 10px 14px; border: 1px solid var(--border-hairline); border-radius: var(--radius-surface); }
    .banner.error { color: var(--danger-text, var(--text-primary)); }
    .empty { margin: 0; color: var(--text-muted); font-style: italic; }
    @media (max-width: 768px) {
      .row { grid-template-columns: 1fr; }
    }
  `],
})
export class ProjectMemoriesComponent {
  private readonly service = inject(ProjectMemoriesService);
  private readonly errors = inject(ErrorMessageService);
  private readonly router = inject(Router);
  private readonly destroyRef = inject(DestroyRef);

  readonly projectId = input.required<string>();
  /** The opened memory; null shows the list. */
  readonly memoryId = input<string | null>(null);

  readonly nameLength = MEMORY_NAME_LENGTH;
  readonly list = signal<ProjectMemories | null>(null);
  readonly error = signal('');
  readonly busy = signal(false);
  readonly confirming = signal(false);
  readonly note = signal<ProjectMemory | null>(null);

  /** Naming a new memory; with `copyOf`, one that starts with that text. */
  readonly fresh = new NewMemory(inject(Injector));
  readonly naming = signal(false);
  readonly copyOf = signal<string | null>(null);

  readonly source = computed(() => {
    const id = this.memoryId();
    return id ? this.service.source(this.projectId(), id) : null;
  });
  private readonly row = computed(() => this.list()?.memories.find((memory) => memory.id === this.memoryId()) ?? null);
  /** The list knows a new name first (a rename); the text's own read knows
   *  one that the list was read too early for. */
  readonly name = computed(() => this.row()?.name ?? this.note()?.name ?? '');
  /** Who has it: from its own read, which is the newer one. */
  readonly users = computed(() => {
    const [note, row] = [this.note(), this.row()];
    return {
      officers: note?.officers ?? row?.officers ?? [],
      automations: note?.automations ?? row?.automations ?? [],
    };
  });
  readonly inUse = computed(() => this.users().officers.length > 0 || this.users().automations.length > 0);

  constructor() {
    effect(() => {
      this.projectId();
      untracked(() => {
        this.list.set(null);
        this.load();
      });
    });
    // Another memory, or back to the list: what was open for this one closes,
    // and the list shows what was changed.
    let shown: string | null = null;
    effect(() => {
      const id = this.memoryId();
      untracked(() => {
        this.naming.set(false);
        this.confirming.set(false);
        this.error.set('');
        this.note.set(null);
        if (shown && !id && this.list()) this.load();
        shown = id;
      });
    });
  }

  load(): void {
    const project = this.projectId();
    this.service.list(project).pipe(takeUntilDestroyed(this.destroyRef)).subscribe({
      next: (list) => {
        if (project !== this.projectId()) return;
        this.error.set('');
        this.list.set(list);
      },
      error: (err) => {
        if (project !== this.projectId()) return;
        this.error.set(this.errors.translate(err, 'projectMemories.loadFailed'));
      },
    });
  }

  reasonKey(all: ProjectMemories): string {
    return memoryReasonKey(all.reason, false);
  }

  openForm(copyOf: string | null): void {
    this.fresh.type('');
    this.copyOf.set(copyOf);
    this.naming.set(true);
  }

  /** Go to a memory: one that was just made, or that has the wanted name. */
  open(memory: {id: string}): void {
    this.naming.set(false);
    this.load();
    const {commands, queryParams} = memoryLink(this.projectId(), memory.id);
    void this.router.navigate(commands, {queryParams});
  }

  rename(id: string, wanted: string): void {
    const name = wanted.trim();
    if (!name || name === this.name() || this.busy()) return;
    this.change(this.service.rename(this.projectId(), id, name), (renamed) =>
      this.list.update((list) => list && {
        ...list,
        memories: list.memories.map((memory) => (memory.id === id ? {...memory, name: renamed.name} : memory)),
      }));
  }

  remove(id: string): void {
    this.change(this.service.delete(this.projectId(), id), () => {
      this.list.update((list) => list && {...list, memories: list.memories.filter((memory) => memory.id !== id)});
      void this.router.navigate(['/projects', this.projectId()], {queryParams: {tab: 'memories'}});
    });
  }

  private change<T>(request: Observable<T>, done: (answer: T) => void): void {
    if (this.busy()) return;
    const project = this.projectId();
    this.busy.set(true);
    this.error.set('');
    request.pipe(takeUntilDestroyed(this.destroyRef)).subscribe({
      next: (answer) => {
        this.busy.set(false);
        if (project === this.projectId()) done(answer);
      },
      error: (err) => {
        this.busy.set(false);
        if (project === this.projectId()) this.error.set(this.errors.translate(err, 'projectMemories.changeFailed'));
      },
    });
  }
}
