import {DatePipe} from '@angular/common';
import {ChangeDetectionStrategy, Component, computed, DestroyRef, effect, inject, input, signal} from '@angular/core';
import {takeUntilDestroyed} from '@angular/core/rxjs-interop';
import {Router, RouterLink} from '@angular/router';
import {TranslocoPipe, TranslocoService} from '@jsverse/transloco';
import {Observable, Subject, catchError, merge, of, switchMap, timer} from 'rxjs';
import {AutomationsService, ProjectOfficer, ProjectOfficers} from '../../core/services/automations.service';
import type {WorkMemory} from '../../core/models/api.model';
import {takenMemory} from '../../core/services/project-memories.service';
import {MemoryNameComponent} from '../memories/memory-name.component';
import {agoPhrase} from '../legion/legion-words';
import {AppButtonComponent} from '../../ui/button';
import {AppDialogComponent} from '../../ui/dialog';
import {AppInputComponent} from '../../ui/input';
import {AppRadioComponent, AppRadioGroupComponent} from '../../ui/radio-group';
import {AppIconComponent} from '../../ui/icon';

@Component({
  selector: 'app-project-officers',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [
    DatePipe, RouterLink, TranslocoPipe, AppButtonComponent, AppDialogComponent, AppInputComponent, AppIconComponent,
    AppRadioComponent, AppRadioGroupComponent, MemoryNameComponent,
  ],
  template: `
    @if (create()) {
      <div class="setup">
        <label>
          {{ 'projectOfficers.name' | transloco }}
          <app-input [value]="name()" (valueChange)="name.set($event); kept.set(null)" [disabled]="busy()"
            [placeholder]="'projectOfficers.example' | transloco" />
        </label>
        <app-button size="sm" variant="primary" [disabled]="busy() || !validName()" (clicked)="setup()">
          {{ 'projectOfficers.setup' | transloco }}
        </app-button>
      </div>
      @if (kept(); as memory) {
        <!-- An officer that was removed left its memory here. Going on with
             it is a choice: the new officer would take over its open work. -->
        <div class="warning kept" role="alert" data-testid="officer-kept-memory">
          <span>{{ 'projectOfficers.keptMemory' | transloco: {name: memory.name} }}</span>
          <app-button size="sm" variant="secondary" data-action="take-over" [disabled]="busy()" (clicked)="setup(memory)">
            {{ 'projectOfficers.takeOver' | transloco }}
          </app-button>
        </div>
      } @else {
        <p class="muted">{{ (duplicate() ? 'projectOfficers.taken' : 'projectOfficers.defaults') | transloco }}</p>
      }
    }
    @if (error()) { <p role="alert">{{ error() }}</p> }
    @if (loadFailed()) {
      <p role="alert">{{ 'projectOfficers.loadFailed' | transloco }}</p>
      <app-button size="sm" variant="secondary" (clicked)="refresh.next()">{{ 'projectOfficers.retry' | transloco }}</app-button>
    } @else if (officers() === null) {
      <p role="status">{{ 'projectOfficers.loading' | transloco }}</p>
    } @else {
      @for (officer of officers(); track officer.name) {
        <article>
          <header>
            <h3>{{ officer.name }}</h3>
            @if (officer.state === 'Held') { <span>{{ 'projectOfficers.held' | transloco }}</span> }
            @if (officer.waiting_run) { <span>{{ 'projectOfficers.queued' | transloco }}</span> }
            <div class="actions">
              @if (run() && officer.state === 'Active' && officer.worker?.enabled) {
                <app-button variant="primary" size="sm" data-action="run"
                  [disabled]="busy() || officer.waiting_run" (clicked)="runWorker(officer)">
                  {{ 'automations.list.runNow' | transloco }}
                </app-button>
              }
              @if (canTalk() && officer.worker) {
                <app-button variant="secondary" size="sm" data-action="talk" [disabled]="busy()"
                  (clicked)="talk(officer)">{{ 'projectOfficers.talk' | transloco }}</app-button>
              }
              @if (manage()) {
                <app-button variant="secondary" size="sm" data-action="hold" [disabled]="busy()"
                  (clicked)="toggleHold(officer)">
                  {{ (officer.state === 'Held' ? 'projectOfficers.release' : 'projectOfficers.hold') | transloco }}
                </app-button>
                <app-button variant="secondary" size="sm" data-action="remove" [disabled]="busy()"
                  (clicked)="askRemoval(officer)">{{ 'projectOfficers.removeOfficer' | transloco }}</app-button>
              }
            </div>
          </header>
          <p class="memory" data-testid="officer-memory">
            @if (memoryOf(officer); as memory) {
              {{ 'projectOfficers.memory' | transloco }}
              <app-memory-name [memory]="memory" [projectId]="projectId()" />
            } @else {
              <span class="muted">{{ 'projectOfficers.noMemory' | transloco }}</span>
            }
          </p>
          @for (warning of officer.warnings; track warning.code) {
            <p class="warning" role="note">
              <app-icon size="inherit">warning</app-icon>
              <span>{{ warning.code === 'project_knowledge_not_selected'
                ? ('projectOfficers.noKnowledge' | transloco: {connector: warning.connector_name})
                : warning.message }}</span>
            </p>
          }
          @for (role of roles; track role) {
            @let half = officer[role];
            <div class="half">
              <strong>
                <app-icon size="inherit">{{ role === 'wake' ? 'alarm' : 'work_outline' }}</app-icon>
                {{ 'projectOfficers.' + role | transloco }}
              </strong>
              @if (half) {
                <div>
                  <span>{{ (half.enabled ? 'automations.list.enabled' : 'automations.list.disabled') | transloco }}</span>
                  @if (half.schedule) {
                    <code>{{ half.schedule.cron }}</code> {{ half.schedule.timezone }}
                  } @else {
                    {{ 'automations.editor.onDemand' | transloco }}
                  }
                  @if (half.next_run_at) {
                    <div class="muted">{{ 'projectOfficers.next' | transloco }} {{ half.next_run_at | date:'short' }}</div>
                  }
                </div>
                <div>
                  @if (half.last_job_id) {
                    <a [routerLink]="['/jobs', half.last_job_id]">
                      @if (half.last_outcome === 'wake' || half.last_outcome === 'no_wake') {
                        {{ (half.last_outcome === 'wake' ? 'projectOfficers.woken' : 'projectOfficers.noWake') | transloco }}
                      } @else if (half.last_job_status) {
                        {{ 'jobs.status.' + half.last_job_status | transloco }}
                      } @else {
                        {{ 'projectOfficers.last' | transloco }}
                      }
                    </a>
                    @if (half.last_job_created_at && half.last_job_status === 'processing') {
                      <div class="muted" [title]="half.last_job_created_at | date:'medium'">{{ age(half.last_job_created_at) }}</div>
                    } @else {
                      <div class="muted">{{ half.last_job_created_at | date:'short' }}</div>
                    }
                  } @else { <span class="muted">{{ 'projectOfficers.never' | transloco }}</span> }
                  @if (half.last_status) { <div>{{ half.last_status }}</div> }
                </div>
                <a routerLink="/automations" [queryParams]="{automation: half.automation_id}">
                  {{ (manage() ? 'common.edit' : 'automations.list.view') | transloco }}
                </a>
              } @else { <span role="alert">{{ 'projectOfficers.missing' | transloco }}</span> }
            </div>
          }
        </article>
      } @empty { <p>{{ 'projectOfficers.empty' | transloco }}</p> }
    }

    <app-dialog [open]="removing() !== null" (closed)="removing.set(null)" size="sm"
      [title]="'projectOfficers.removeTitle' | transloco">
      @if (removing(); as officer) {
        <p class="dialog-text">{{ 'projectOfficers.removeText' | transloco: {name: officer.name} }}</p>
        @if (officer.memory) {
          <app-radio-group class="fate" orientation="vertical" [(value)]="memoryFate"
            [attr.aria-label]="'projectOfficers.memory' | transloco">
            <app-radio value="keep"><span class="choice">
              <strong>{{ 'projectOfficers.keepMemory' | transloco }}</strong>
              <span class="muted">{{ 'projectOfficers.keepMemoryHint' | transloco }}</span>
            </span></app-radio>
            <app-radio value="delete"><span class="choice">
              <strong>{{ 'projectOfficers.deleteMemory' | transloco }}</strong>
              <span class="muted">{{ 'projectOfficers.deleteMemoryHint' | transloco }}</span>
            </span></app-radio>
          </app-radio-group>
        }
      }
      <ng-container appDialogActions>
        <app-button size="sm" variant="secondary" (clicked)="removing.set(null)">{{ 'common.cancel' | transloco }}</app-button>
        <app-button size="sm" variant="danger" data-action="confirm-remove" (clicked)="remove()">
          {{ 'projectOfficers.removeOfficer' | transloco }}
        </app-button>
      </ng-container>
    </app-dialog>
  `,
  styles: [`
    :host { display: block; overflow-wrap: anywhere; }
    header, .actions, .setup, strong { display: flex; align-items: center; flex-wrap: wrap; gap: .75rem; }
    .setup { align-items: flex-end; }
    label { display: grid; gap: .4rem; width: min(100%, 22rem); }
    article { margin-block: 1.5rem; border-block-end: 1px solid var(--border-color); }
    h3 { margin: 0; font-size: 1.1rem; }
    header { padding-bottom: .75rem; }
    .actions { margin-inline-start: auto; }
    .half { display: grid; grid-template-columns: minmax(9rem, 1fr) 2fr 2fr auto; gap: 1rem;
      padding-block: 1rem; border-top: 1px solid var(--border-color); align-items: baseline; }
    strong { gap: .5rem; }
    a { color: var(--accent-color); text-underline-offset: .2em; }
    code { margin-inline: .5rem; font-family: var(--font-mono); }
    .muted { color: var(--text-secondary); font-size: .875rem; line-height: 1.6; }
    .warning { display: flex; align-items: baseline; gap: .5rem; margin: 0 0 .75rem; padding: .5rem .75rem;
      border-radius: var(--radius-control); background: var(--warning-tint); font-size: .875rem; line-height: 1.6; }
    .warning span { min-width: 0; }
    .kept { flex-wrap: wrap; margin-block-start: .75rem; }
    .memory { margin: 0 0 .75rem; font-size: .875rem; }
    .dialog-text { margin: 0 0 1rem; line-height: 1.5; overflow-wrap: anywhere; }
    .choice, .choice strong, .choice .muted { display: block; }
    [role=alert] { color: var(--error-color); }
    @media (max-width: 760px) {
      .half { grid-template-columns: 1fr auto; gap: .6rem; }
      .half div { grid-column: 1 / -1; }
      .half > a { grid-area: 1 / 2; }
      .actions { margin-inline-start: 0; width: 100%; }
    }
  `],
})
export class ProjectOfficersComponent {
  readonly projectId = input.required<string>();
  private readonly listing = signal<ProjectOfficers | null>(null);
  readonly manage = computed(() => this.listing()?.permissions?.manage ?? false);
  readonly create = computed(() => this.listing()?.permissions?.create ?? false);
  readonly run = computed(() => this.listing()?.permissions?.run ?? false);
  readonly canTalk = computed(() => this.listing()?.permissions?.talk ?? false);
  private readonly router = inject(Router);
  private readonly service = inject(AutomationsService);
  private readonly i18n = inject(TranslocoService);
  private readonly destroyRef = inject(DestroyRef);
  private readonly now = signal(new Date().toISOString());
  readonly roles = ['wake', 'worker'] as const;
  readonly refresh = new Subject<void>();
  readonly officers = computed(() => this.listing()?.officers ?? null);
  readonly loadFailed = signal(false);
  readonly busy = signal(false);
  readonly error = signal('');
  readonly name = signal('');
  /** The memory that has the wanted name, left by an officer that was
   *  removed or made by somebody. */
  readonly kept = signal<{id: string; name: string} | null>(null);
  /** The officer whose removal is asked for, and what becomes of its memory. */
  readonly removing = signal<ProjectOfficer | null>(null);
  readonly memoryFate = signal<'keep' | 'delete' | null>('keep');
  readonly duplicate = computed(() => this.officers()?.some(o => o.name === this.name().trim()));
  readonly validName = computed(() => !!this.officers() && !this.loadFailed() && !this.duplicate()
    && /^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$/.test(this.name().trim()));

  constructor() {
    effect(onCleanup => {
      const id = this.projectId();
      this.name.set('');
      this.kept.set(null);
      this.removing.set(null);
      this.error.set('');
      this.busy.set(false);
      this.listing.set(null);
      const sub = merge(of(null), timer(30000, 30000), this.refresh).pipe(
        switchMap(() => this.service.listOfficers(id).pipe(catchError(() => of(null)))),
      ).subscribe(rows => {
        this.now.set(new Date().toISOString());
        this.loadFailed.set(rows === null);
        this.listing.set(rows);
      });
      onCleanup(() => sub.unsubscribe());
    });
  }

  age(created: string): string {
    return agoPhrase(created, this.now(), (key, params) => this.i18n.translate(key, params));
  }

  memoryOf(officer: ProjectOfficer): WorkMemory | null {
    return officer.memory && officer.memory_id ? {id: officer.memory_id, name: officer.memory, deleted: false} : null;
  }

  /** A new officer with a memory of its own, or one that goes on with the
   *  memory that has its name. */
  setup(goOnWith?: {name: string}): void {
    if (!this.create() || !this.validName()) return;
    this.kept.set(null);
    this.perform(this.service.setupOfficer(this.projectId(), this.name().trim(), goOnWith?.name),
      () => this.name.set(''),
      err => {
        this.kept.set(takenMemory(err));
        return this.kept() !== null;
      });
  }

  askRemoval(officer: ProjectOfficer): void {
    if (!this.manage()) return;
    this.memoryFate.set('keep');
    this.removing.set(officer);
  }

  remove(): void {
    const officer = this.removing();
    this.removing.set(null);
    if (!officer || !this.manage()) return;
    this.perform(this.service.removeOfficer(this.projectId(), officer.name, this.memoryFate() ?? 'keep'));
  }

  toggleHold(officer: ProjectOfficer): void {
    if (!this.manage()) return;
    this.perform(this.service.setOfficerHold(this.projectId(), officer.name, officer.state !== 'Held'));
  }

  runWorker(officer: ProjectOfficer): void {
    if (!this.run() || !officer.worker?.enabled || officer.state === 'Held' || officer.waiting_run) return;
    this.perform(this.service.runNow(officer.worker.automation_id));
  }

  talk(officer: ProjectOfficer): void {
    if (!this.canTalk() || !officer.worker) return;
    this.perform(this.service.talkToOfficer(this.projectId(), officer.name), result => {
      void this.router.navigate(['/sessions', result.thread_id]);
    });
  }

  /** `refused` says whether it has dealt with the refusal itself. */
  private perform<T>(request: Observable<T>, done?: (result: T) => void, refused?: (err: unknown) => boolean): void {
    if (this.busy()) return;
    const project = this.projectId();
    this.busy.set(true);
    this.error.set('');
    request.pipe(takeUntilDestroyed(this.destroyRef)).subscribe({
      next: result => {
        if (project !== this.projectId()) return;
        this.busy.set(false);
        done?.(result);
        this.refresh.next();
      },
      error: err => {
        if (project !== this.projectId()) return;
        this.busy.set(false);
        if (err.status === 412) this.refresh.next();
        if (refused?.(err)) return;
        const reason = err.error?.detail;
        this.error.set(typeof reason === 'string' ? reason
          : typeof reason?.message === 'string' ? reason.message : this.i18n.translate('projectOfficers.failed'));
      },
    });
  }
}
