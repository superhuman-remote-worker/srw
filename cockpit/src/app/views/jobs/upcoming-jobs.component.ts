import {HttpErrorResponse} from '@angular/common/http';
import {ChangeDetectionStrategy, Component, computed, inject, input, OnDestroy, OnInit, output, signal} from '@angular/core';
import {RouterLink} from '@angular/router';
import {TranslocoPipe, TranslocoService} from '@jsverse/transloco';
import {ProjectMemberRole} from '../../core/models/api.model';
import {ScheduledJob, StartTime} from '../../core/models/scheduled-job.model';
import {ErrorMessageService} from '../../core/services/error-message.service';
import {I18nService} from '../../core/services/i18n.service';
import {ScheduledJobsService} from '../../core/services/scheduled-jobs.service';
import {SettingsService} from '../../core/services/settings.service';
import {UserService} from '../../core/services/user.service';
import {mayChangeJob} from '../../core/util/job-control';
import {awayInWords, nextFullHour, startClock, wallClockInWords} from '../../core/util/zoned-time';
import {AppButtonComponent} from '../../ui/button';
import {AppDialogComponent} from '../../ui/dialog';
import {AppFormFieldComponent} from '../../ui/form-field';
import {AppIconComponent} from '../../ui/icon';
import {AppIconButtonComponent} from '../../ui/icon-button';
import {AppTextareaComponent} from '../../ui/textarea';
import {AppToastService} from '../../ui/toast';
import {StartTimeFieldsComponent, startTimeProblem} from './start-time-fields.component';

/** Rows shown before "Show all". */
const SHOWN = 3;
const LOOK_AGAIN_MS = 30_000;
/** While one is about to start, so its job shows up soon after. */
const LOOK_AGAIN_SOON_MS = 5_000;

/**
 * "Upcoming": the jobs that start once at a set time, above the job list.
 *
 * One that has started leaves the strip and shows up in the list. One that could
 * not start stays, with the reason, until somebody clears it away or gives it
 * another time.
 */
@Component({
  selector: 'app-upcoming-jobs',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [
    RouterLink, TranslocoPipe, AppButtonComponent, AppDialogComponent, AppFormFieldComponent,
    AppIconComponent, AppIconButtonComponent, AppTextareaComponent, StartTimeFieldsComponent,
  ],
  template: `
    @if (rows().length > 0) {
      <section class="upcoming" aria-labelledby="upcoming-title" data-testid="upcoming-jobs">
        <h2 id="upcoming-title" class="head">
          {{ 'jobs.upcoming.title' | transloco }}
          <span class="count">{{ rows().length }}</span>
        </h2>
        <ul class="rows">
          @for (row of shown(); track row.id) {
            <li class="row" [class.failed]="row.state === 'failed'" data-testid="upcoming-job">
              <app-icon size="sm" class="mark">{{ row.state === 'failed' ? 'error' : 'schedule' }}</app-icon>
              <div class="what">
                <p class="when">
                  <strong>{{ when(row) }}</strong>
                  @if (row.state === 'planned') {
                    <span class="soft">
                      @if (row.starting) { {{ 'jobs.upcoming.starting' | transloco }} } @else { {{ away(row) }} }
                    </span>
                  }
                  @if (row.timezone !== settings.timezone()) {
                    <span class="soft">{{ row.timezone }}</span>
                  }
                </p>
                <p class="task" [title]="row.description ?? ''">{{ row.description || ('jobs.upcoming.usualTask' | transloco) }}</p>
                @if (row.state === 'failed') {
                  <p class="reason">{{ 'jobs.upcoming.failed' | transloco }} {{ row.status_text }}</p>
                } @else if (row.waits_for) {
                  <p [class]="row.waits_for === 'in_line' ? 'soft' : 'reason waiting'">{{ 'jobs.upcoming.waits.' + row.waits_for | transloco }}</p>
                } @else if (row.delayed) {
                  <p class="reason waiting">{{ 'jobs.upcoming.delayed' | transloco }} {{ row.status_text }}</p>
                }
                <p class="soft from">
                  <span>{{ (isMine(row) ? 'jobs.upcoming.byYou' : 'jobs.upcoming.by') | transloco: {name: row.user_name ?? '?'} }}</span>
                  @if (row.planned_by_thread_id; as thread) {
                    @if (isMine(row)) {
                      <a [routerLink]="['/sessions', thread]">{{ 'jobs.upcoming.inSession' | transloco }}</a>
                    } @else {
                      <span>{{ 'jobs.upcoming.inSession' | transloco }}</span>
                    }
                  } @else if (row.planned_by_job_id; as job) {
                    <a [routerLink]="['/jobs']" [queryParams]="{job}">{{ 'jobs.upcoming.inJob' | transloco }}</a>
                  }
                  @if (row.officer) {
                    <span class="project">{{ 'jobs.upcoming.ofOfficer' | transloco: {name: row.officer} }}</span>
                  } @else if (row.memory_name) {
                    <span class="project">{{ 'jobs.upcoming.withMemory' | transloco: {name: row.memory_name} }}</span>
                  }
                  @if (row.project_name) {
                    <span class="project">{{ row.project_name }}</span>
                  }
                </p>
              </div>
              @if (mayChange(row)) {
                <div class="acts">
                  <app-icon-button
                    size="sm"
                    [ariaLabel]="(row.state === 'failed' ? 'jobs.upcoming.planAgain' : 'jobs.upcoming.change') | transloco"
                    [tooltip]="(row.state === 'failed' ? 'jobs.upcoming.planAgain' : 'jobs.upcoming.change') | transloco"
                    [disabled]="row.starting"
                    (clicked)="edit(row)"
                  >
                    <app-icon size="sm">{{ row.state === 'failed' ? 'event_repeat' : 'edit' }}</app-icon>
                  </app-icon-button>
                  <app-icon-button
                    size="sm"
                    variant="danger"
                    [ariaLabel]="(row.state === 'failed' ? 'jobs.upcoming.clear' : 'jobs.upcoming.cancel') | transloco"
                    [tooltip]="(row.state === 'failed' ? 'jobs.upcoming.clear' : 'jobs.upcoming.cancel') | transloco"
                    [disabled]="row.starting"
                    (clicked)="row.state === 'failed' ? remove(row) : cancelling.set(row)"
                  >
                    <app-icon size="sm">close</app-icon>
                  </app-icon-button>
                </div>
              }
            </li>
          }
        </ul>
        @if (rows().length > SHOWN) {
          <app-button variant="ghost" size="sm" (clicked)="all.set(!all())">
            {{ (all() ? 'jobs.upcoming.showFewer' : 'jobs.upcoming.showAll') | transloco: {count: rows().length} }}
          </app-button>
        }
      </section>
    }

    <app-dialog
      [open]="editing() !== null"
      [title]="(editing()?.state === 'failed' ? 'jobs.upcoming.planAgain' : 'jobs.upcoming.changeTitle') | transloco"
      [closeLabel]="'common.close' | transloco"
      (closed)="editing.set(null)"
    >
      @if (editing()) {
        <app-start-time-fields idPrefix="upcoming" [(start)]="start" [disabled]="saving()" />
        <app-form-field class="edit-task" [label]="'jobs.create.taskLabel' | transloco" forId="upcoming-task">
          <app-textarea inputId="upcoming-task" [rows]="6" [disabled]="saving()" [(value)]="task" />
        </app-form-field>
        @if (problem(); as text) {
          <p class="reason" role="alert">{{ text }}</p>
        }
      }
      <div appDialogActions>
        <app-button variant="secondary" (clicked)="editing.set(null)">{{ 'common.cancel' | transloco }}</app-button>
        <app-button variant="primary" [loading]="saving()" [disabled]="!task().trim() && !!editing()?.description" (clicked)="save()">
          {{ 'common.save' | transloco }}
        </app-button>
      </div>
    </app-dialog>

    <app-dialog
      [open]="cancelling() !== null"
      [title]="'jobs.upcoming.cancelTitle' | transloco"
      [closeLabel]="'common.close' | transloco"
      size="sm"
      (closed)="cancelling.set(null)"
    >
      <p class="task">{{ cancelling()?.description || ('jobs.upcoming.usualTask' | transloco) }}</p>
      <p class="soft">{{ 'jobs.upcoming.cancelHint' | transloco }}</p>
      <div appDialogActions>
        <app-button variant="secondary" (clicked)="cancelling.set(null)">{{ 'jobs.upcoming.keep' | transloco }}</app-button>
        <app-button variant="danger" (clicked)="remove(cancelling()!)">{{ 'jobs.upcoming.cancel' | transloco }}</app-button>
      </div>
    </app-dialog>
  `,
  styles: [`
    :host { display: block; flex-shrink: 0; }
    p { margin: 0; }
    .upcoming { margin: 0.75rem 1rem 0; border: 1px solid var(--border-hairline); border-radius: var(--radius-surface); background: var(--surface-0); padding: 8px 12px; }
    .head { margin: 0 0 2px; font-size: 12px; font-weight: 600; color: var(--text-secondary); }
    .count { margin-left: 4px; color: var(--text-muted); font-weight: 400; }
    .rows { list-style: none; margin: 0; padding: 0; }
    .row { display: flex; align-items: flex-start; gap: 10px; padding: 8px 0; }
    .row + .row { border-top: 1px solid var(--border-hairline); }
    .mark { flex-shrink: 0; margin-top: 1px; color: var(--text-muted); }
    .failed .mark, .reason { color: var(--danger); }
    .what { flex: 1; min-width: 0; font-size: 13px; line-height: 1.45; color: var(--text-primary); }
    .when, .from { display: flex; flex-wrap: wrap; gap: 0 10px; }
    .soft { font-size: 12px; color: var(--text-muted); }
    .soft a { color: inherit; text-decoration: underline; }
    .task { display: -webkit-box; -webkit-line-clamp: 2; -webkit-box-orient: vertical; overflow: hidden; overflow-wrap: anywhere; }
    .reason { font-size: 12px; overflow-wrap: anywhere; }
    .reason.waiting { color: var(--warning); }
    .project { overflow-wrap: anywhere; }
    .acts { display: flex; flex-shrink: 0; gap: 2px; }
    .edit-task { display: block; margin-top: 14px; }
    @media (max-width: 768px) { .upcoming { margin: 8px 8px 0; padding: 8px; } }
  `],
})
export class UpcomingJobsComponent implements OnInit, OnDestroy {
  private readonly scheduled = inject(ScheduledJobsService);
  private readonly users = inject(UserService);
  private readonly errors = inject(ErrorMessageService);
  private readonly toast = inject(AppToastService);
  private readonly transloco = inject(TranslocoService);
  private readonly i18n = inject(I18nService);
  protected readonly settings = inject(SettingsService);
  protected readonly SHOWN = SHOWN;

  /** The caller's role per project: a viewer gets no buttons. */
  readonly roles = input<ReadonlyMap<string, ProjectMemberRole>>(new Map());
  /** One of them has become a job. */
  readonly started = output<void>();

  readonly rows = signal<ScheduledJob[]>([]);
  readonly all = signal(false);
  readonly shown = computed(() => (this.all() ? this.rows() : this.rows().slice(0, SHOWN)));

  readonly editing = signal<ScheduledJob | null>(null);
  readonly cancelling = signal<ScheduledJob | null>(null);
  readonly start = signal<StartTime>({start_at: '', timezone: 'UTC'});
  readonly task = signal('');
  readonly saving = signal(false);
  readonly problem = signal<string | null>(null);

  private timer: ReturnType<typeof setTimeout> | null = null;
  private gone = false;

  ngOnInit(): void {
    this.load();
  }

  ngOnDestroy(): void {
    this.gone = true;
    if (this.timer) clearTimeout(this.timer);
  }

  load(): void {
    if (this.timer) clearTimeout(this.timer);
    if (document.visibilityState === 'hidden') {
      this.lookAgain();
      return;
    }
    this.scheduled.upcoming().subscribe({
      next: (rows) => {
        const left = this.rows().some((old) => old.state === 'planned' && !rows.some((row) => row.id === old.id));
        this.rows.set(rows);
        if (left) this.started.emit();
        this.lookAgain();
      },
      // What is on screen stays; the next look may work.
      error: () => this.lookAgain(),
    });
  }

  private lookAgain(): void {
    if (this.gone) return;
    const soon = Date.now() + LOOK_AGAIN_SOON_MS;
    const due = this.rows().some((row) => row.state === 'planned' && !row.delayed && Date.parse(row.start_at) <= soon);
    this.timer = setTimeout(() => this.load(), due ? LOOK_AGAIN_SOON_MS : LOOK_AGAIN_MS);
  }

  when(row: ScheduledJob): string {
    return wallClockInWords(startClock(row), this.i18n.activeLang());
  }

  away(row: ScheduledJob): string {
    return awayInWords(row.start_at, this.i18n.activeLang());
  }

  isMine(row: ScheduledJob): boolean {
    return row.user_id === this.users.currentUser()?.id;
  }

  mayChange(row: ScheduledJob): boolean {
    return mayChangeJob(row, this.users.currentUser(), (id) => this.roles().get(id));
  }

  edit(row: ScheduledJob): void {
    this.problem.set(null);
    this.task.set(row.description ?? '');
    this.start.set({
      start_at: row.state === 'failed' ? nextFullHour(row.timezone) : startClock(row),
      timezone: row.timezone,
    });
    this.editing.set(row);
  }

  /** Sends what changed. One that failed is planned again, so its time always goes along. */
  save(): void {
    const row = this.editing();
    if (!row || this.saving()) return;
    const start = this.start();
    const moved = row.state === 'failed' || start.start_at !== startClock(row) || start.timezone !== row.timezone;
    const task = this.task().trim();
    const reworded = task !== (row.description ?? '').trim();
    if (!moved && !reworded) {
      this.editing.set(null);
      return;
    }
    const wrong = moved ? startTimeProblem(start) : null;
    if (wrong) {
      this.problem.set(this.transloco.translate(wrong));
      return;
    }
    this.saving.set(true);
    this.scheduled.change(row.id, {...(moved ? start : {}), ...(reworded ? {description: task} : {})}).subscribe({
      next: () => {
        this.saving.set(false);
        this.editing.set(null);
        this.load();
      },
      error: (error) => {
        this.saving.set(false);
        this.problem.set(this.reason(error));
      },
    });
  }

  remove(row: ScheduledJob): void {
    this.cancelling.set(null);
    this.scheduled.cancel(row.id).subscribe({
      next: () => this.rows.update((rows) => rows.filter((other) => other.id !== row.id)),
      error: (error) => {
        this.toast.danger(this.reason(error));
        this.load();
      },
    });
  }

  /** Too late to change it: said in the reader's language. Anything else is the server's text. */
  private reason(error: unknown): string {
    const code = error instanceof HttpErrorResponse ? error.error?.detail?.code : null;
    const known = ['already_started', 'starting_now', 'cancelled'].includes(code);
    return known ? this.transloco.translate(`jobs.upcoming.refused.${code}`) : this.errors.translate(error, 'errors.unknown');
  }
}
