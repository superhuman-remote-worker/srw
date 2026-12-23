import {Component, computed, DestroyRef, effect, inject, OnInit, signal, untracked, viewChild} from '@angular/core';
import {takeUntilDestroyed} from '@angular/core/rxjs-interop';
import {Title} from '@angular/platform-browser';
import {ActivatedRoute, Router} from '@angular/router';
import {TranslocoPipe} from '@jsverse/transloco';
import {ApiService} from '../../core/services/api.service';
import {DataService} from '../../core/services/data.service';
import {JobSummary} from '../../core/models/audit.model';
import {jobHeading} from '../../core/util/job-name';
import {SidebarToggleComponent} from '../../shell/sidebar-toggle/sidebar-toggle.component';
import {JobReviewComponent} from './job-review.component';
import {AppButtonComponent} from '../../ui/button';
import {AppIconComponent} from '../../ui/icon';
import {AppIconButtonComponent} from '../../ui/icon-button';
import {AppMenuComponent, AppMenuItemComponent, AppMenuTriggerDirective} from '../../ui/menu';
import {AppSpinnerComponent} from '../../ui/spinner';

/**
 * `/jobs/review?job=<id>`: one result at a time, with the jobs waiting for a
 * decision in the header. The job is in the address, so a result can be
 * linked to and survives a reload; without one the first waiting job opens.
 */
@Component({
  selector: 'app-job-review-page',
  standalone: true,
  imports: [
    TranslocoPipe,
    SidebarToggleComponent,
    JobReviewComponent,
    AppButtonComponent,
    AppIconComponent,
    AppIconButtonComponent,
    AppMenuComponent,
    AppMenuItemComponent,
    AppMenuTriggerDirective,
    AppSpinnerComponent,
  ],
  template: `
    <div class="page">
      <header class="page-header">
        <app-sidebar-toggle />
        <span class="header-title">{{ 'jobReviewPage.title' | transloco }}</span>
        <div class="queue" [attr.aria-label]="'jobReviewPage.listAriaLabel' | transloco" role="group">
          @if (pendingJobs().length > 0) {
            @if (position() > 0 && pendingJobs().length > 1) {
              <app-icon-button size="sm" [ariaLabel]="'jobReviewPage.previous' | transloco" [tooltip]="'jobReviewPage.previous' | transloco" (clicked)="step(-1)"><app-icon size="sm">chevron_left</app-icon></app-icon-button>
            }
            <app-button variant="ghost" size="sm" [appMenuTrigger]="queueMenu" menuPlacement="bottom-end" data-testid="review-queue">
              {{ queueLabel().key | transloco: queueLabel().params }}
              <app-icon size="sm">arrow_drop_down</app-icon>
            </app-button>
            <app-menu #queueMenu>
              @for (job of pendingJobs(); track job.id) {
                <app-menu-item (activated)="selectJob(job.id)" [attr.aria-current]="job.id === currentJobId() ? 'true' : null">
                  <app-icon size="sm" class="queue-mark">{{ job.id === currentJobId() ? 'check' : '' }}</app-icon>{{ jobName(job) || job.id.slice(0, 8) }}
                </app-menu-item>
              }
            </app-menu>
            @if (position() > 0 && pendingJobs().length > 1) {
              <app-icon-button size="sm" [ariaLabel]="'jobReviewPage.next' | transloco" [tooltip]="'jobReviewPage.next' | transloco" (clicked)="step(1)"><app-icon size="sm">chevron_right</app-icon></app-icon-button>
            }
          }
          <app-icon-button
            size="sm"
            [ariaLabel]="'jobReviewPage.refresh' | transloco"
            [tooltip]="'jobReviewPage.refresh' | transloco"
            [disabled]="isLoading()"
            (clicked)="refresh()"
          >
            <app-icon size="sm">refresh</app-icon>
          </app-icon-button>
        </div>
      </header>

      <main class="page-body">
        @if (currentJobId()) {
          <app-job-review [hasNext]="position() === 0 && pendingJobs().length > 0" (decided)="refreshQueue()" (openNext)="selectJob(pendingJobs()[0].id)" />
        } @else if (isLoading()) {
          <div class="state" role="status">
            <app-spinner size="lg" tone="accent" />
            <p>{{ 'jobReviewPage.loading' | transloco }}</p>
          </div>
        } @else if (pendingJobs().length === 0) {
          <div class="state">
            <app-icon size="xl">task_alt</app-icon>
            <p class="state-title">{{ 'jobReviewPage.empty' | transloco }}</p>
            <p>{{ 'jobReviewPage.emptyHint' | transloco }}</p>
            <app-button variant="secondary" (clicked)="openJobs()">{{ 'jobReviewPage.openJobs' | transloco }}</app-button>
          </div>
        }
      </main>
    </div>
  `,
  styles: `
    :host { display: block; height: 100%; }
    .page { display: flex; flex-direction: column; height: 100%; }
    .page-header { display: flex; flex-shrink: 0; align-items: center; gap: 8px; min-height: 48px; box-sizing: border-box; padding: 8px 12px; border-bottom: 1px solid var(--border-hairline); background: var(--panel-header-bg); }
    .header-title { color: var(--text-primary); font-size: 0.875rem; font-weight: 600; }
    .queue { display: flex; align-items: center; gap: 2px; margin-left: auto; }
    .queue-mark { flex: none; width: 1em; margin-right: 8px; }
    .page-body { flex: 1; min-height: 0; background: var(--app-bg); }
    .state { display: flex; flex-direction: column; align-items: center; justify-content: center; gap: 8px; height: 100%; padding: 24px; box-sizing: border-box; color: var(--text-muted); text-align: center; }
    @media (max-width: 359px) { .header-title { display: none; } }
    .state p { max-width: 44ch; margin: 0; line-height: 1.5; }
    .state-title { color: var(--text-primary); font-size: 1rem; font-weight: 600; }
    .state app-button { margin-top: 8px; }
  `,
})
export class JobReviewPageComponent implements OnInit {
  private readonly api = inject(ApiService);
  private readonly data = inject(DataService);
  private readonly route = inject(ActivatedRoute);
  private readonly router = inject(Router);

  readonly pendingJobs = signal<JobSummary[]>([]);
  readonly jobName = jobHeading;
  readonly isLoading = signal(true);
  readonly currentJobId = this.data.currentJobId;
  /** 1-based place of the open job in the queue; 0 for a job not waiting. */
  readonly position = computed(
    () => this.pendingJobs().findIndex((job) => job.id === this.currentJobId()) + 1,
  );
  readonly queueLabel = computed(() => {
    const count = this.pendingJobs().length;
    const index = this.position();
    if (index > 0) return {key: 'jobReviewPage.position', params: {index, count}};
    return {key: count === 1 ? 'jobReviewPage.waiting_one' : 'jobReviewPage.waiting_other', params: {count}};
  });
  private readonly review = viewChild(JobReviewComponent);

  constructor() {
    // The tab says which job is open, among others and to a screen reader.
    const tab = inject(Title);
    const app = tab.getTitle();
    effect(() => {
      const job = this.review()?.title();
      tab.setTitle(job ? `${job} · ${app}` : app);
    });
    inject(DestroyRef).onDestroy(() => tab.setTitle(app));
    // The address names the job: a link, the back button, a reload.
    this.route.queryParamMap.pipe(takeUntilDestroyed()).subscribe((params) => {
      const linked = params.get('job');
      if (linked && linked !== this.currentJobId()) this.data.setCurrentJob(linked);
    });
    effect(() => {
      const job = this.currentJobId();
      untracked(() => {
        if (!job || this.route.snapshot.queryParamMap.get('job') === job) return;
        void this.router.navigate([], {relativeTo: this.route, queryParams: {job}, replaceUrl: true});
      });
    });
    // Open the first waiting job when nothing is selected. `untracked` so a
    // refresh of the queue never moves someone off the result they are reading.
    effect(() => {
      const jobs = this.pendingJobs();
      untracked(() => {
        if (jobs.length > 0 && !this.currentJobId()) this.data.setCurrentJob(jobs[0].id);
      });
    });
  }

  ngOnInit(): void {
    this.refreshQueue();
  }

  /** The page's one refresh: the open job and the queue. */
  refresh(): void {
    this.review()?.refresh();
    this.refreshQueue();
  }

  refreshQueue(): void {
    this.isLoading.set(true);
    this.api.getJobs('pending_review').subscribe((jobs) => {
      this.pendingJobs.set(jobs);
      this.isLoading.set(false);
    });
  }

  selectJob(jobId: string): void {
    // A new address, so the back button returns to the job before; the
    // address then sets the job.
    void this.router.navigate([], {relativeTo: this.route, queryParams: {job: jobId}});
  }

  step(by: number): void {
    const jobs = this.pendingJobs();
    const index = this.position() - 1;
    if (index < 0 || jobs.length < 2) return;
    this.selectJob(jobs[(index + by + jobs.length) % jobs.length].id);
  }

  openJobs(): void {
    void this.router.navigate(['/jobs']);
  }
}
