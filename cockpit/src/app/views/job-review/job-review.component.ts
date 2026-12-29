import {
  Component,
  DestroyRef,
  ElementRef,
  Injectable,
  computed,
  effect,
  inject,
  input,
  linkedSignal,
  output,
  signal,
  untracked,
  viewChild,
  WritableSignal,
} from '@angular/core';
import {NgTemplateOutlet} from '@angular/common';
import {toSignal} from '@angular/core/rxjs-interop';
import {forkJoin, Observable, of, tap, timeout} from 'rxjs';
import {Router} from '@angular/router';
import {TranslocoPipe, TranslocoService} from '@jsverse/transloco';
import {MarkdownComponent} from 'ngx-markdown';
import {ApiService, IdeSessionStatus, JobResumeOptions} from '../../core/services/api.service';
import {CapabilitiesService} from '../../core/services/capabilities.service';
import {DataService} from '../../core/services/data.service';
import {JobArtifactService} from '../../core/services/job-artifact.service';
import {UserService} from '../../core/services/user.service';
import {WorkspaceFileDownloadService} from '../../core/services/workspace-file-download.service';
import {WorkspaceFileLinkDirective} from '../../core/markdown/workspace-file-link.directive';
import {Datasource, Job, JobProgress, ProjectMemberRole, PullRequestStatus, RepositoryForge} from '../../core/models/api.model';
import type {JobResult, JobResultCheck, JobResultCheckStatus} from '../../core/models/job-result.model';
import {VMCreationWaitComponent} from '../../core/components/vm-creation-wait.component';
import {mayChangeJob, projectRoles} from '../../core/util/job-control';
import {environment} from '../../core/environment';
import {AppButtonComponent} from '../../ui/button';
import {AppBadgeComponent, type BadgeTone} from '../../ui/badge';
import {AppIconComponent} from '../../ui/icon';
import {AppTextareaComponent} from '../../ui/textarea';
import {AppSpinnerComponent} from '../../ui/spinner';
import {AppCopyFieldComponent} from '../../ui/copy-field';
import {AppConfirmNameDialogComponent} from '../../ui/confirm-name-dialog';
import {AppToastService} from '../../ui/toast';
import {JobDiffReviewComponent} from '../job-diff-review/job-diff-review.component';
import {JobResultContentService} from './job-result-content.service';
import {JobResultDeskComponent} from './job-result-desk.component';
import {JobResultExcerptComponent} from './job-result-excerpt.component';
import {
  checkCounts,
  codeSpans,
  COULD_NOT_DO_PART,
  DeskItem,
  deskItems,
  headline,
  headlineParts,
  listed,
  problemCount,
  resultPhase,
  reviewCounts,
  repeatsSummary,
  statedReason,
  summaryLead,
  taskLead,
  taskText,
  verdictLines,
  verdictTitleKey,
} from './job-result-presentation';
import {
  asRecord,
  canResumeFromJobsList,
  canResumeJob,
  effectiveJobStatus,
  heldCopy,
  jobBadgeKey,
  jobStatusTone as sharedJobStatusTone,
  pausedCopy,
  pausedWait,
} from '../../core/util/job-status';
import {
  workspaceContractSummary as formatWorkspaceContractSummary,
  workspaceContractTitle as formatWorkspaceContractTitle,
  workspaceContractWarns as warnsForWorkspaceContract,
} from '../../core/util/workspace-contract-presentation';
import {ideSourceNote} from '../../core/util/ide-note';
import {VmIdeTab, reserveVmIdeTab} from '../../core/util/vm-ide-tab';
import {jobRunsInVm, unsavedFilesAreKept, workspaceLifecycleReasonKey} from '../../core/util/vm-lifecycle';
import {jobWorkspaceUrl} from '../../core/util/job-workspace-url';
import {jobHeading} from '../../core/util/job-name';
import {MemoryNameComponent} from '../memories/memory-name.component';
import {
  checkoutCaptureState,
  jobCloudAction,
  jobOutboxRecord,
  noProjectFolderChanges,
} from '../../core/util/job-cloud';

/** The server looks at the job's repository; the decision does not wait longer for it. */
const RESULT_TIMEOUT_MS = 15_000;
/** How often an open page asks whether a running job has moved on. */
const FOLLOW_MS = 8_000;
/** A second click this soon is the end of a double click, not an answer. */
const DOUBLE_CLICK_MS = 600;

type JobHold = Partial<Pick<JobProgress, 'held_by' | 'held_by_job_id'>>;

function holdOf(progress: JobProgress): JobHold {
  return {held_by: progress.held_by ?? null, held_by_job_id: progress.held_by_job_id};
}

/** What was being written about a job, by its ID, for as long as the app is open. */
@Injectable({providedIn: 'root'})
export class JobFeedbackDrafts extends Map<string, string> {}

function scrollBehavior(): ScrollBehavior {
  return window.matchMedia?.('(prefers-reduced-motion: reduce)').matches ? 'auto' : 'smooth';
}

interface FrozenJobData {
  freeze_type?: string;    // "phase_boundary" | "job_complete" | "vm_upgrade_required"
  summary?: string;
  notes?: string;
  task_status?: string;    // "could_not_do" when the agent says it could not do the task; absent otherwise
  command?: string;        // sudo command that triggered vm_upgrade_required freeze
}

export interface JobPullRequest {
  forge: RepositoryForge;
  repo: string;
  number: number;
  url: string;
  head: string;
  base: string;
}

const REPOSITORY_FORGES = new Set<RepositoryForge>(['github', 'gitea', 'gitlab']);

function safeHttpUrl(value: unknown): string | null {
  if (typeof value !== 'string' || !value.trim()) return null;
  try {
    const parsed = new URL(value.trim());
    if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') return null;
    parsed.username = '';
    parsed.password = '';
    return parsed.toString();
  } catch {
    return null;
  }
}

/** Convert a credential-redacted HTTPS/SSH clone URL into its repository page. */
export function repositoryWebUrl(connectionUrl: string | null | undefined): string | null {
  const raw = connectionUrl?.trim();
  if (!raw) return null;

  // SCP-like Git syntax is not understood by URL, but is common for repository
  // connectors: git@github.com:owner/repo.git.
  const scp = raw.match(/^(?:[^@/:\s]+@)?([^/:\s]+):(.+)$/);
  if (scp && !raw.includes('://')) {
    return repositoryWebUrl(`https://${scp[1]}/${scp[2]}`);
  }

  try {
    const parsed = new URL(raw);
    if (!['http:', 'https:', 'ssh:', 'git:'].includes(parsed.protocol)) return null;
    const protocol = parsed.protocol === 'http:' ? 'http:' : 'https:';
    const path = parsed.pathname.replace(/\/+$/, '').replace(/\.git$/i, '');
    if (!parsed.hostname || !path || path === '/') return null;
    const port = parsed.port ? `:${parsed.port}` : '';
    return `${protocol}//${parsed.hostname}${port}${path}`;
  } catch {
    return null;
  }
}

/** Build the forge's browser route for a branch in an attached repository. */
export function repositoryBranchUrl(
  connectionUrl: string | null | undefined,
  branch: string | null | undefined,
  forge: RepositoryForge | null | undefined,
): string | null {
  const repoUrl = repositoryWebUrl(connectionUrl);
  const ref = branch?.trim();
  if (!repoUrl || !ref || !forge) return null;
  const encodedRef = ref.split('/').map(encodeURIComponent).join('/');
  const route = forge === 'github' ? 'tree' : forge === 'gitlab' ? '-/tree' : 'src/branch';
  return `${repoUrl}/${route}/${encodedRef}`;
}

/** Read and validate the structured record written by ``repo_open_pr``. */
export function pullRequestFromJob(job: Job | null): JobPullRequest | null {
  const raw = asRecord(asRecord(job?.context)?.['pull_request']);
  const forge = raw?.['forge'];
  const repo = raw?.['repo'];
  const number = raw?.['number'];
  const head = raw?.['head'];
  const base = raw?.['base'];
  const url = safeHttpUrl(raw?.['url']);
  if (
    typeof forge !== 'string' ||
    !REPOSITORY_FORGES.has(forge as RepositoryForge) ||
    typeof repo !== 'string' ||
    !repo.trim() ||
    typeof number !== 'number' ||
    !Number.isInteger(number) ||
    number < 1 ||
    typeof head !== 'string' ||
    !head.trim() ||
    typeof base !== 'string' ||
    !base.trim() ||
    !url
  ) {
    return null;
  }
  return {
    forge: forge as RepositoryForge,
    repo: repo.trim(),
    number,
    url,
    head: head.trim(),
    base: base.trim(),
  };
}

/** Prefer the connector named by the PR when a job attached several repos. */
export function selectDeliveryRepository(
  datasources: Datasource[],
  pullRequest: JobPullRequest | null,
): Datasource | null {
  const repositories = datasources.filter((item) => item.type === 'repository');
  if (!pullRequest) return repositories.length === 1 ? repositories[0] : null;
  const wanted = pullRequest.repo.replace(/^\/+|\/+$/g, '').toLowerCase();
  const wantedHost = new URL(pullRequest.url).hostname.toLowerCase();
  const matched = repositories.find((item) => {
    const webUrl = repositoryWebUrl(item.connection_url);
    if (!webUrl) return false;
    try {
      const parsed = new URL(webUrl);
      const path = parsed.pathname.replace(/^\/+|\/+$/g, '').toLowerCase();
      return (
        parsed.hostname.toLowerCase() === wantedHost &&
        (path === wanted || path.endsWith(`/${wanted}`))
      );
    } catch {
      return false;
    }
  });
  return matched ?? null;
}

/**
 * The file a declared deliverable names in the job's repository, spelled as
 * the server spells it (`normalize_deliverable`). Null for what is no file
 * there: a knowledge note (`kb:`), a pull request (`pr:`), a web address, a
 * folder, or a file of an attached clone (`repos/`).
 */
export function deliverableFilePath(deliverable: string): string | null {
  const path = deliverable.trim().replace(/^(\.\/)+/, '').replace(/^\//, '').replace(/^repo\//, '');
  if (/^[a-z]+:/i.test(path) || path.startsWith('repos/')) return null;
  return path.split('/').some((part) => ['', '.', '..'].includes(part)) ? null : path;
}

/**
 * One job's result: the verdict in words, the work itself, what was checked,
 * and the decision.
 *
 * Shown on `/jobs/review` and as a workbench panel, so it lays itself out by
 * its own width. A job that is not waiting for a decision shows the same
 * result without the decision bar. Three stops have no result to show and
 * keep their own body: a pause between phases, a job that needs a VM, and a
 * project-folder diff.
 */
@Component({
  selector: 'app-job-review',
  standalone: true,
  imports: [
    TranslocoPipe,
    AppButtonComponent,
    AppBadgeComponent,
    AppIconComponent,
    AppTextareaComponent,
    AppSpinnerComponent,
    AppCopyFieldComponent,
    AppConfirmNameDialogComponent,
    JobDiffReviewComponent,
    JobResultDeskComponent,
    JobResultExcerptComponent,
    MarkdownComponent,
    NgTemplateOutlet,
    VMCreationWaitComponent,
    WorkspaceFileLinkDirective,
    MemoryNameComponent,
  ],
  providers: [JobResultContentService],
  template: `
    <!-- Why the job stands where it does: a text of our own, else the server's. -->
    <ng-template #why>
      @if (vmWait(); as creation) {
        <app-vm-creation-wait [creation]="creation" />
      } @else if (waitCopy(); as copy) {
        <p class="verdict-line" data-testid="result-waits">{{ copy.key | transloco: copy.params }}</p>
        @if (stoppedParent()) {
          <app-button variant="secondary" size="sm" (clicked)="openParent()" data-testid="review-open-parent">{{ 'jobs.action.openParent' | transloco }}</app-button>
        }
      } @else {
        <p class="verdict-line reason" data-testid="result-reason">@for (part of reason(); track $index) {@if (part.code) {<code>{{ part.text }}</code>} @else {{{ part.text }}}}</p>
      }
    </ng-template>
    <div class="review">
      @if (!currentJobId()) {
        <div class="empty">
          <p>{{ 'jobReview.empty.selectJob' | transloco }}</p>
        </div>
      } @else if (opening()) {
        <div class="empty empty--loading" role="status">
          <app-spinner size="lg" tone="accent" />
          <p>{{ 'jobReview.loading' | transloco }}</p>
        </div>
      } @else if (!job()) {
        <div class="empty">
          <p>{{ 'jobReview.empty.notFound' | transloco }}</p>
        </div>
      } @else if (diffPending()) {
        <!-- Mode A diff review (see knowledge-history/done/job_cloud_export.md).
             @defer keeps the review surface (and Monaco's loader with it) out
             of the initial bundle, which sits at 2.70MB against a 2.75MB
             hard-error budget. It is only lazy if EVERY usage site defers it —
             the two in persistent-chat.component.ts do too. -->
        @defer {
          <app-job-diff-review
            [jobId]="job()!.id"
            (resolved)="onDiffResolved($event)"
          />
        } @placeholder {
          <div class="empty"></div>
        }
      } @else {
        <div class="scroll" #scroller>
          <article class="result">
            <header class="head">
              <h1 class="title" tabindex="-1">{{ title() }}</h1>
              <p class="byline">
                <span>{{ (handedIn()?.recorded_at ? 'jobResult.byline.finished' : 'jobResult.byline.created') | transloco: {date: formatDate(handedIn()?.recorded_at || job()!.created_at)} }}</span>
                @if (expert(); as name) {
                  {{ ' ' }}<span>{{ 'jobResult.byline.expert' | transloco: {name: name} }}</span>
                }
                @if (job()!.memory; as memory) {
                  {{ ' ' }}<span data-testid="job-memory">{{ 'jobResult.byline.memory' | transloco }} <app-memory-name [memory]="memory" [projectId]="job()!.project_id ?? null" /></span>
                }
                @if (projectName(); as name) {
                  {{ ' ' }}<span>{{ 'jobResult.byline.project' | transloco: {name: name} }}</span>
                }
                @if (phase() !== 'waiting' && !holdUnknown()) {
                  <app-badge [tone]="waitsFor() === 'decision' ? 'warning' : jobStatusTone(effectiveJobStatus(job()!))" size="sm">
                    @if (badgeKey(); as statusKey) {
                      {{ statusKey | transloco }}
                    } @else {
                      {{ effectiveJobStatus(job()!) }}
                    }
                  </app-badge>
                }
                @if (job()!.review_skipped) {
                  <app-badge tone="warning" size="sm" data-testid="review-skipped">{{ 'jobs.detail.reviewSkippedLabel' | transloco }}</app-badge>
                  {{ ' ' }}<span>{{ 'jobs.detail.reviewSkippedHint' | transloco }}</span>
                }
              </p>
            </header>

            @if (task(); as text) {
              <section class="part part--task" aria-labelledby="result-task" data-testid="result-task">
                <app-job-result-excerpt [text]="text" [(open)]="taskOpen" [moreLabel]="'jobResult.task.more' | transloco" [lessLabel]="'jobResult.task.less' | transloco">
                  <h2 id="result-task">{{ 'jobResult.part.task' | transloco }}</h2>
                  <p class="task-text">{{ taskOpen() ? text : taskLead(text) }}</p>
                </app-job-result-excerpt>
              </section>
            }

            <section class="part part--result" [attr.aria-label]="(freezeType() ? 'jobResult.part.status' : 'jobResult.part.result') | transloco">
              <div class="outcome" [class.outcome--beside]="hasRows()">
                <div class="outcome-main">
                  @if (freezeType() === 'vm_upgrade_required') {
                    <div class="verdict" data-state="look" data-testid="review-vm-upgrade">
                      <app-icon class="verdict-mark" size="lg">terminal</app-icon>
                      <div>
                        <h2 class="verdict-title">{{ 'jobReview.vmUpgrade.title' | transloco }}</h2>
                        <p class="verdict-line">{{ 'jobReview.vmUpgrade.reason' | transloco }}</p>
                        @if (stopCommand(); as command) {
                          <code class="command">{{ command }}</code>
                        }
                        <p class="verdict-line">{{ 'jobReview.vmUpgrade.hint' | transloco }}</p>
                        @if (waitsFor() === 'decision') {
                          <app-button variant="primary" size="sm" (clicked)="openRequest()" data-testid="review-open-request">{{ 'jobs.action.approveRequest' | transloco }}</app-button>
                        }
                      </div>
                    </div>
                  } @else if (freezeType() === 'phase_boundary') {
                    <div class="verdict" data-state="pause" data-testid="review-phase-boundary">
                      <app-icon class="verdict-mark" size="lg">pause</app-icon>
                      <div>
                        <h2 class="verdict-title">{{ 'jobResult.pause.title' | transloco }}</h2>
                        <p class="verdict-line">{{ 'jobResult.pause.text' | transloco }}</p>
                      </div>
                    </div>
                  } @else if (handedIn()) {
                    @if (resultFailed()) {
                      <p class="stale" role="alert">
                        {{ 'jobResult.failed.stale' | transloco }}
                        <button type="button" class="link" (click)="refresh()">{{ 'jobResult.viewer.retry' | transloco }}</button>
                      </p>
                    }
                    <div class="verdict" [attr.data-state]="underway() ? 'pause' : verdictState()" data-testid="result-verdict">
                      <app-icon class="verdict-mark" size="lg">{{ verdictIcon() }}</app-icon>
                      <div>
                        <h2 class="verdict-title" [attr.data-testid]="notDone() && namesProblems() ? 'task-not-done' : null">{{ headline() }}</h2>
                        @if (hasWhy()) {
                          <ng-container [ngTemplateOutlet]="why" />
                        }
                        @if (phase() === 'working' && sentFeedback(); as text) {
                          <p class="verdict-line">{{ 'jobResult.decision.sent' | transloco }}</p>
                          <blockquote class="sent">{{ text }}</blockquote>
                        } @else {
                          @if (notDone() && !namesProblems()) {
                            <p class="verdict-line" data-testid="task-not-done"><span data-tone="problem">{{ 'jobReview.taskNotDone' | transloco }}</span></p>
                          }
                          @if (points().length) {
                            <ul class="points">
                              @for (line of points(); track line.key) {
                                <li class="verdict-line" [attr.data-tone]="line.tone">{{ 'jobResult.' + line.key | transloco: line.params }}</li>
                              }
                            </ul>
                          }
                          @if (facts().length) {
                            <p class="verdict-line">
                              @for (line of facts(); track line.key) {
                                <span>{{ 'jobResult.' + line.key | transloco: line.params }}</span>{{ ' ' }}
                              }
                            </p>
                          }
                        }
                      </div>
                    </div>
                  } @else if (settled() && resultFailed()) {
                    <div class="verdict" data-state="look" role="alert">
                      <app-icon class="verdict-mark" size="lg">cloud_off</app-icon>
                      <div>
                        <h2 class="verdict-title">{{ 'jobResult.failed.title' | transloco }}</h2>
                        <p class="verdict-line">{{ (retryFailed() ? 'jobResult.failed.again' : 'jobResult.failed.text') | transloco }}</p>
                        <app-button variant="primary" size="sm" [loading]="retrying()" (clicked)="retry()" data-testid="result-retry">{{ 'jobResult.viewer.retry' | transloco }}</app-button>
                      </div>
                    </div>
                  } @else if (settled()) {
                    <div class="verdict" [attr.data-state]="failed() ? 'problem' : 'pause'">
                      <app-icon class="verdict-mark" size="lg">{{ underway() ? 'hourglass_empty' : failed() ? 'close' : 'remove' }}</app-icon>
                      <div>
                        <h2 class="verdict-title">{{ 'jobResult.none.' + (underway() ? 'title' : failed() ? 'titleFailed' : 'titleEnded') | transloco }}</h2>
                        @if (hasWhy()) {
                          <ng-container [ngTemplateOutlet]="why" />
                        } @else {
                          <p class="verdict-line">{{ (underway() ? 'jobResult.none.text' : 'jobResult.none.textEnded') | transloco }}</p>
                        }
                      </div>
                    </div>
                  }

                  @if (summary(); as text) {
                    <app-job-result-excerpt class="said" [text]="text" [more]="summaryLead() !== text.trim()" [(open)]="summaryOpen" [moreLabel]="'jobResult.summary.more' | transloco" [lessLabel]="'jobResult.task.less' | transloco" data-testid="result-summary">
                      <h3>{{ 'jobReview.sections.summary' | transloco }}</h3>
                      @if (notDone() && !handedIn()) {
                        <!-- Without a verdict that says it. -->
                        <p class="verdict-line" data-testid="task-not-done"><span data-tone="problem">{{ 'jobReview.taskNotDone' | transloco }}</span></p>
                      }
                      <markdown class="prose canvas-markdown" appWorkspaceFileLink (workspaceFileOpen)="downloadFile($event)" [data]="summaryOpen() ? text : summaryLead()"></markdown>
                    </app-job-result-excerpt>
                  }
                </div>

                <!-- One line each, with its count; a row opens by itself when it
                     holds what stands against the result. -->
                @if (hasRows()) {
                  <div class="folds">
                    @if (handedIn()?.checks?.length) {
                      <details class="fold" data-testid="result-checks">
                        <summary>
                          <app-icon size="sm">chevron_right</app-icon>
                          <h3>{{ 'jobResult.checks.title' | transloco }}</h3>
                          <span class="fold-counts">
                            @for (row of checkRow(); track row.key) {
                              <span [attr.data-tone]="row.tone">{{ 'jobResult.' + row.key | transloco: {count: row.count} }}</span>
                            }
                          </span>
                        </summary>
                        <div class="fold-body">
                          <ul class="checks">
                            @for (check of handedIn()!.checks; track $index) {
                              <li class="check" [attr.data-status]="check.status">
                                <app-icon class="check-mark" size="md" [ariaLabel]="'jobResult.checks.' + check.status | transloco">{{ checkIcon(check.status) }}</app-icon>
                                <div class="check-body">
                                  <p class="check-title">{{ check.title }}@if (check.status === 'not_checked') {{{ ' ' }}<span class="check-status">{{ 'jobResult.checks.not_checked' | transloco }}</span>}</p>
                                  @if (check.detail) {
                                    <p class="check-detail">{{ check.detail }}</p>
                                  }
                                  @if (evidenceOf(check).length) {
                                    <p class="check-links">
                                      @for (item of evidenceOf(check); track item.id) {
                                        <button type="button" class="link" (click)="showItem(item.id)">{{ item.name }}</button>
                                      }
                                    </p>
                                  }
                                </div>
                              </li>
                            }
                          </ul>
                        </div>
                      </details>
                    }

                    @if (handedIn()?.review; as review) {
                      <details class="fold" data-testid="result-review">
                        <summary>
                          <app-icon size="sm">chevron_right</app-icon>
                          <h3>{{ 'jobResult.review.title' | transloco }}</h3>
                          <span class="fold-counts">
                            @for (row of reviewRow(); track row.key) {
                              <span [attr.data-tone]="row.tone">{{ 'jobResult.' + row.key | transloco: {count: row.count} }}</span>
                            }
                          </span>
                        </summary>
                        <div class="fold-body">
                          <p class="review-state">{{ (review.open_findings.length ? 'jobResult.review.open' : review.state === 'approved' ? 'jobResult.review.clean' : 'jobResult.review.returned') | transloco: {rounds: review.rounds} }}</p>
                          @if (review.open_findings.length) {
                            <ul class="findings">
                              @for (finding of review.open_findings; track finding.id) {
                                <li><strong [attr.data-blocking]="finding.blocking || null">{{ (finding.blocking ? 'jobResult.review.mustFix' : 'jobResult.review.remark') | transloco }}</strong> {{ finding.text }}</li>
                              }
                            </ul>
                          }
                        </div>
                      </details>
                    }

                    @if (notes(); as text) {
                      <details class="fold" data-testid="result-notes">
                        <summary>
                          <app-icon size="sm">chevron_right</app-icon>
                          <h3>{{ 'jobReview.sections.agentNotes' | transloco }}</h3>
                        </summary>
                        <div class="fold-body">
                          <markdown class="prose canvas-markdown" appWorkspaceFileLink (workspaceFileOpen)="downloadFile($event)" [data]="text"></markdown>
                        </div>
                      </details>
                    }

                    @if (handedIn()?.citations; as citations) {
                      <div class="fold fold--flat">
                        <h3>{{ 'jobResult.citations.title' | transloco }}</h3>
                        <span class="fold-counts">{{ 'jobResult.citations.text' | transloco: {verified: citations.verified, total: citations.total} }}</span>
                      </div>
                    }
                  </div>
                }
              </div>

              @if (items().length) {
                <app-job-result-desk [items]="items()" />
              }
            </section>

            <section class="part part--next" aria-labelledby="result-next">
              <h2 id="result-next">{{ 'jobResult.part.next' | transloco }}</h2>

              <dl class="ways">
                @if (sourceRepositoryUrl() || deliveryBranchUrl() || pullRequest()) {
                  <div class="way" data-testid="result-code">
                    <dt>{{ 'jobResult.next.code' | transloco }}</dt>
                    <dd class="links">
                      @if (pullRequest(); as pr) {
                        <app-button variant="ghost" size="sm" (clicked)="openExternal(pr.url)">
                          <app-icon size="sm">merge_type</app-icon>
                          {{ 'jobReview.links.pullRequest' | transloco: { number: pr.number } }}
                          @if (pullRequestStatus(); as live) {
                            <span class="link-state" [attr.data-state]="live.state">{{ ('jobReview.links.pullRequestState.' + live.state) | transloco }}</span>
                          } @else if (pullRequestStatusUnavailable()) {
                            <span class="link-state">{{ 'jobReview.links.pullRequestState.unavailable' | transloco }}</span>
                          }
                        </app-button>
                      }
                      @if (deliveryBranchUrl()) {
                        <app-button variant="ghost" size="sm" (clicked)="openExternal(deliveryBranchUrl()!)">
                          <app-icon size="sm">account_tree</app-icon>
                          {{ 'jobReview.links.branch' | transloco: { branch: deliveryBranch() } }}
                        </app-button>
                      }
                      @if (sourceRepositoryUrl()) {
                        <app-button variant="ghost" size="sm" (clicked)="openExternal(sourceRepositoryUrl()!)">
                          <app-icon size="sm">code</app-icon>
                          {{ 'jobReview.links.sourceRepository' | transloco }}
                        </app-button>
                      }
                      @if (pullRequest() && sourceRepository()) {
                        <app-button variant="ghost" size="sm" [loading]="reviewSessionLoading()" [title]="'jobReview.reviewSessionHint' | transloco" (clicked)="reviewInSession()">
                          <app-icon size="sm">forum</app-icon>
                          {{ (reviewSessionLoading() ? 'jobReview.actions.preparingReviewSession' : 'jobReview.actions.reviewInSession') | transloco }}
                        </app-button>
                      }
                    </dd>
                  </div>
                }

                <!-- The job's outbox: its deliverables copied into a cloud folder
                     shared with its owner, re-synced on demand, for any job whose
                     project-folder diff is not waiting for review. Export and open
                     are two separate clicks: the export takes longer than the
                     browser's transient-activation window, so an auto-open after it
                     would be popup-blocked. -->
                @if (cloudAction() !== 'none' && (job()!.exported_folder_url || outbox() || (canChange() && hasDeliverables()))) {
                  <div class="way">
                    <dt>{{ 'jobResult.cloud.title' | transloco }}</dt>
                    <dd>
                      @if (outbox(); as record) {
                        <p class="quiet" data-outbox-state [attr.data-state]="record.state">
                          @if (record.state === 'failed') {
                            {{ 'jobReview.outbox.failed' | transloco:{ reason: ('jobReview.outbox.reason.' + record.reason) | transloco } }}
                          } @else {
                            {{ (record.files === 1 ? 'jobReview.outbox.delivered_one' : 'jobReview.outbox.delivered_other') | transloco:{ count: record.files } }}
                            @if (record.unshared; as unshared) {
                              {{ ' ' }}<span data-outbox-unshared>{{ 'jobReview.outbox.unshared.' + unshared | transloco }}</span>
                            }
                          }
                        </p>
                      }
                      <div class="links">
                        @if (job()!.exported_folder_url) {
                          <app-button variant="ghost" size="sm" (clicked)="openExportedFolder()">
                            <app-icon size="sm">cloud</app-icon>
                            {{ 'jobReview.links.openCloudFolder' | transloco }}
                          </app-button>
                        }
                        @if (canChange()) {
                          <!-- The re-sync writes into the owner's cloud folder: not for a viewer. -->
                          <app-button variant="ghost" size="sm" [loading]="isExportingToCloud()" (clicked)="exportToCloud()" data-testid="review-export">
                            <app-icon size="sm">{{ job()!.exported_at ? 'sync' : 'cloud_upload' }}</app-icon>
                            @if (isExportingToCloud()) {
                              {{ 'jobReview.actions.exportingToCloud' | transloco }}
                            } @else if (job()!.exported_at) {
                              {{ 'jobReview.actions.resyncCloudFolder' | transloco }}
                            } @else {
                              {{ 'jobReview.actions.exportToCloud' | transloco }}
                            }
                          </app-button>
                        }
                      </div>
                      @if (canChange()) {
                        <p class="quiet">{{ (job()!.exported_at ? 'jobReview.cloudFolderDisclaimer' : 'jobResult.cloud.hint') | transloco }}</p>
                      }
                    </dd>
                  </div>
                }

                <!-- A project folder copy that goes through review but has no
                     diff: say so, rather than show nothing. -->
                @if (noProjectFolderChanges(job()!)) {
                  <div class="way">
                    <dt>{{ 'jobResult.next.projectFolder' | transloco }}</dt>
                    <dd><p class="quiet" data-no-project-folder-changes>{{ projectFolderCopyKey() | transloco }}</p></dd>
                  </div>
                }

                @if (getJobWorkspaceUrl() || (hasSnapshot() && canChange()) || unsaved() || job()!.snapshot_kept_until) {
                  <div class="way">
                    <dt>{{ 'jobResult.next.workspace' | transloco }}</dt>
                    <dd>
                      @if (getJobWorkspaceUrl() || (hasSnapshot() && canChange())) {
                        <div class="links">
                          @if (getJobWorkspaceUrl()) {
                            <app-button variant="ghost" size="sm" (clicked)="openJobWorkspace()">
                              <app-icon size="sm">folder_open</app-icon>
                              {{ 'jobReview.links.jobWorkspace' | transloco }}
                            </app-button>
                          }
                          @if (hasSnapshot() && canChange()) {
                            <!-- The IDE edits the job's workspace: not for a viewer. -->
                            <app-button variant="ghost" size="sm" [loading]="ideLoading()" (clicked)="openIde()">
                              <app-icon size="sm">edit_square</app-icon>
                              {{ (ideLoading() ? 'jobReview.links.startingIde' : 'jobReview.links.openIde') | transloco }}
                            </app-button>
                          }
                        </div>
                      }
                      @if (unsaved(); as files) {
                        <p class="quiet" role="status" data-testid="result-files-unsaved">
                          <strong>{{ 'jobs.lifecycle.state.unsaved' | transloco }}</strong>
                          @if (files.reason_code) { · {{ lifecycleReasonKey(files.reason_code) | transloco }} }
                          @if (files.next_retry_at) { · {{ 'jobs.lifecycle.nextRetry' | transloco }}: {{ formatDate(files.next_retry_at) }} }
                          @if (unsavedFilesAreKept(files)) { · {{ (files.kept_until ? 'jobs.lifecycle.keptUntil' : 'jobs.lifecycle.keptForGood') | transloco: {time: files.kept_until ? formatDate(files.kept_until, true) : ''} }} }
                        </p>
                      } @else if (job()!.snapshot_kept_until; as until) {
                        <p class="quiet" data-testid="result-files-kept">{{ 'jobs.detail.filesKeptUntil' | transloco }}: {{ formatDate(until, true) }}</p>
                      }
                    </dd>
                  </div>
                }
              </dl>

              <details class="fold" data-testid="result-details">
                <summary>
                  <app-icon size="sm">chevron_right</app-icon>
                  <h3>{{ 'jobReview.sections.job' | transloco }}</h3>
                </summary>
                <div class="fold-body">
                  <div class="meta">
                    <span class="meta-id">{{ 'jobReview.meta.jobId' | transloco }}<app-copy-field [value]="job()!.id" /></span>
                    @if (handedIn()?.recorded_at) {
                      <span class="meta-item">{{ 'jobReview.meta.created' | transloco: {date: formatDate(job()!.created_at)} }}</span>
                    }
                    @if (job()!.workspace_contract) {
                      <span class="meta-item workspace-contract" [class.warning]="workspaceContractWarns()" [title]="workspaceContractTitle()">{{ workspaceContractSummary() }}</span>
                    }
                    @if (job()!.workspace_lifecycle; as lifecycle) {
                      <span class="meta-item" role="status">{{ ('jobs.lifecycle.state.' + lifecycle.state) | transloco }}</span>
                    }
                  </div>
                </div>
              </details>
            </section>
          </article>

          <!-- One set of buttons, always in reach: the window's lower edge, and
               the page's last line for whoever gets there. -->
          @if (phase() === 'waiting' || restartable() || resultMessage()) {
            <div #dock class="dock">
              <div class="dock-inner" [class.dock-inner--open]="feedbackOpen()">
                @if (resultMessage()) {
                  <p class="message" tabindex="-1" [class.error]="resultIsError()" [attr.role]="resultIsError() ? 'alert' : 'status'">{{ resultMessage() }}</p>
                  @if (offersNext()) {
                    <app-button variant="primary" (clicked)="goOn()" data-testid="review-next">{{ 'jobResult.decision.next' | transloco }}</app-button>
                  }
                }
                @if (restartable() || (phase() === 'waiting' && frozenLoaded())) {
                  @if (!canChange()) {
                    <!-- A project viewer reads the review; approving, continuing and
                         sending feedback need an editor (the server refuses them). -->
                    <p class="quiet" data-testid="review-viewer-hint">{{ 'jobReview.actions.viewerHint' | transloco }}</p>
                  } @else if (feedbackOpen()) {
                    <div class="feedback" (keydown.escape)="closeFeedback()">
                      <app-textarea
                        [(value)]="feedbackText"
                        [placeholder]="'jobReview.actions.feedbackPlaceholder' | transloco"
                        [ariaLabel]="'jobResult.decision.requestChanges' | transloco"
                        [rows]="3"
                      />
                      <div class="dock-actions">
                        <app-button variant="ghost" (clicked)="closeFeedback()">{{ 'jobResult.decision.cancel' | transloco }}</app-button>
                        <app-button variant="primary" [loading]="isResuming()" [disabled]="!feedbackText.trim()" (clicked)="continueWithFeedback()">
                          {{ (isResuming() ? 'jobReview.actions.resuming' : 'jobReview.actions.continueWithFeedback') | transloco }}
                        </app-button>
                      </div>
                    </div>
                  } @else {
                    @if (resultMessage()) {
                      <!-- What was just said comes first. -->
                    } @else if (mergeFirst(); as state) {
                      <p class="dock-note dock-note--must" data-testid="review-merge-first">
                        {{ 'jobResult.decision.' + (state === 'closed' ? 'mergeClosed' : 'mergeFirst') | transloco: {number: pullRequest()!.number} }}
                        <button type="button" class="link" (click)="openExternal(pullRequest()!.url)">{{ 'jobResult.decision.openPullRequest' | transloco }}</button>
                      </p>
                    } @else {
                      <p class="dock-note" [class.dock-note--ways]="startsOver()">{{ 'jobResult.decision.' + noteKey() | transloco: {count: problems()} }}</p>
                    }
                    <div class="dock-actions">
                      @if (startsOver()) {
                        <app-button variant="secondary" (clicked)="startOver()" data-testid="review-start-over">{{ 'jobResult.decision.startOver' | transloco }}</app-button>
                      }
                      @if (!restartable() || takesFeedback() || needsFeedback()) {
                        <app-button [variant]="needsFeedback() || (advice() === 'changes' && !restartable()) ? 'primary' : 'secondary'" (clicked)="openFeedback()" data-testid="review-request-changes">
                          {{ (freezeType() || restartable() ? 'jobResult.decision.giveFeedback' : 'jobResult.decision.requestChanges') | transloco }}
                        </app-button>
                      }
                      @if (needsFeedback()) {
                        <!-- The server refuses to continue without it. -->
                      } @else if (restartable()) {
                        <!-- Whether the same settings do better next time is not known here. -->
                        <app-button [variant]="startsOver() ? 'secondary' : 'primary'" [loading]="isResuming()" (clicked)="continueJob()" data-testid="review-restart">
                          {{ (isResuming() ? 'jobReview.actions.continuing' : 'jobReview.actions.continue') | transloco }}
                        </app-button>
                      } @else if (freezeType() === 'vm_upgrade_required') {
                        <app-button variant="secondary" [loading]="isApproving()" (clicked)="approveStop()" data-testid="review-without-vm">
                          {{ (isApproving() ? 'jobReview.vmUpgrade.resuming' : 'jobReview.vmUpgrade.resumeWithoutVm') | transloco }}
                        </app-button>
                        <app-button variant="primary" [loading]="isUpgrading()" (clicked)="upgradeToVm()">
                          {{ (isUpgrading() ? 'jobReview.vmUpgrade.upgrading' : 'jobReview.vmUpgrade.upgradeToVm') | transloco }}
                        </app-button>
                      } @else if (freezeType() === 'phase_boundary') {
                        <app-button variant="primary" [loading]="isApproving()" (clicked)="approveStop()" data-testid="review-approve-phase">
                          {{ (isApproving() ? 'jobReview.actions.approving' : 'jobReview.actions.approvePhase') | transloco }}
                        </app-button>
                      } @else {
                        <app-button [variant]="advice() === 'approve' ? 'primary' : 'secondary'" [loading]="isApproving()" (clicked)="onApprove()" (focusout)="confirmingApprove.set(false)" data-testid="review-approve">
                          <!-- All its labels in one place: the widest sets the width, and
                               the second click lands where the first one did. -->
                          <span class="labels">
                            @for (key of approveLabels(); track key) {
                              <span [class.unused]="key !== approveLabel()">{{ key | transloco }}</span>
                            }
                          </span>
                        </app-button>
                      }
                    </div>
                  }
                }
              </div>
            </div>
          }
        </div>
      }
      <app-confirm-name-dialog
        [open]="unsavedResume() !== null"
        [title]="'jobs.unsavedResume.title' | transloco"
        [message]="'jobs.unsavedResume.message' | transloco"
        [cancelLabel]="'jobs.unsavedResume.dismiss' | transloco"
        [confirmLabel]="'jobs.unsavedResume.confirm' | transloco"
        confirmVariant="danger"
        (confirmed)="resumeWithoutUnsavedFiles()"
        (dismissed)="keepUnsavedFiles()"
      />
      <!-- For someone who does not see the page change. -->
      <p class="announce" aria-live="polite" data-testid="review-announcement">{{ announcement() }}</p>
    </div>
  `,
  styles: [
    `
      :host { display: block; height: 100%; overflow: hidden; }

      .review { display: flex; flex-direction: column; height: 100%; container: result / inline-size; background: var(--app-bg); color: var(--text-primary); }
      /* What takes the focus stays clear of the decision at the lower edge,
         which grows with the form in it (--dock-height, measured). */
      .scroll { display: flex; flex: 1; flex-direction: column; min-height: 0; overflow-y: auto; scroll-padding-bottom: calc(var(--dock-height, 64px) + 24px); }
      /* What has the focus in the bar itself is in sight: nothing to scroll. */
      .scroll:has(.dock :focus) { scroll-padding-bottom: 0; }
      .announce { position: absolute; width: 1px; height: 1px; margin: -1px; overflow: hidden; clip-path: inset(50%); white-space: nowrap; }
      .result { display: flex; flex: 1 0 auto; flex-direction: column; gap: 24px; width: 100%; max-width: 1440px; box-sizing: border-box; margin: 0 auto; padding: 24px 32px 32px; }

      .empty { display: flex; flex: 1; flex-direction: column; align-items: center; justify-content: center; gap: 12px; padding: 24px; color: var(--text-muted); text-align: center; }
      /* A result that is there at once must not flash a spinner first. */
      .empty--loading { animation: appear 0s 300ms both; }
      @keyframes appear { from { visibility: hidden; } }
      app-job-diff-review { flex: 1; min-height: 0; }

      h2 { margin: 0; font-size: 1.1875rem; font-weight: 600; line-height: 1.3; letter-spacing: -0.015em; }
      h3 { margin: 0; font-size: 0.9375rem; font-weight: 600; line-height: 1.4; letter-spacing: -0.005em; }
      p { margin: 0; }

      .title { max-width: 40ch; margin: 0; font-size: 1.625rem; line-height: 1.2; letter-spacing: -0.02em; text-wrap: balance; overflow-wrap: anywhere; }
      .byline { margin-top: 8px; color: var(--text-muted); font-size: 0.875rem; line-height: 1.5; }
      .byline app-badge { margin-left: 8px; vertical-align: 1px; }

      /* Three parts: what was asked for, what came back, what to do now. */
      .part { display: flex; flex-direction: column; gap: 16px; min-width: 0; }
      .part--result, .part--next { padding-top: 22px; border-top: 1px solid var(--border-hairline); }
      /* Nothing to go on to: only the job's details are left. */
      .part--next:not(:has(.way)) { padding-top: 0; border-top: 0; }
      .part--next:not(:has(.way)) > :is(h2, .ways) { display: none; }
      /* The task belongs to the title above it. */
      .part--task { margin-top: -6px; }
      .part--task h2 { font-size: 0.9375rem; letter-spacing: -0.005em; }
      .task-text { max-width: 66ch; color: var(--text-secondary); font-size: 0.9375rem; line-height: 1.55; white-space: pre-wrap; overflow-wrap: anywhere; }
      .part--task app-job-result-excerpt { --excerpt-lines: 2; }

      /* What came of it, and beside it what was checked. On a narrow page the
         files come between the two: the work belongs on the first screen. */
      .outcome { display: contents; }
      .outcome-main { display: flex; flex-direction: column; gap: 14px; min-width: 0; }
      .part--result .folds { order: 1; }
      @container result (min-width: 1001px) {
        .outcome { display: grid; align-items: start; gap: 40px; margin-bottom: 4px; }
        .outcome--beside { grid-template-columns: minmax(0, 1fr) minmax(280px, 340px); }
        .outcome .folds { margin: -9px 0; }
        .outcome .fold:first-child { border-top: 0; }
        .outcome .fold-counts { flex-basis: 100%; margin-left: 22px; }
        .outcome .fold--flat .fold-counts { margin-left: 0; }
      }

      .verdict { display: grid; grid-template-columns: auto minmax(0, 1fr); gap: 14px; }
      .verdict:not(:has(.verdict-line)) { align-items: center; }
      .verdict-mark { display: grid; place-items: center; width: 40px; height: 40px; border-radius: 50%; color: var(--text-secondary); background: var(--surface-0); }
      .verdict[data-state='ready'] .verdict-mark { color: var(--on-success); background: var(--success); }
      .verdict[data-state='look'] .verdict-mark { color: var(--on-warning); background: var(--warning); }
      .verdict[data-state='problem'] .verdict-mark { color: var(--on-danger); background: var(--danger); }
      .verdict-title { margin-bottom: 3px; text-wrap: pretty; overflow-wrap: anywhere; }
      .verdict-line { max-width: 66ch; overflow-wrap: anywhere; color: var(--text-secondary); font-size: 0.9375rem; line-height: 1.5; }
      .verdict-line [data-tone='problem'] { color: var(--text-primary); }
      .title:focus { outline: none; }
      .points { display: flex; flex-direction: column; gap: 1px; margin: 0; padding: 0; list-style: none; }
      .points .verdict-line { position: relative; padding-left: 16px; color: var(--text-primary); }
      .points .verdict-line::before { content: ''; position: absolute; top: 0.6em; left: 2px; width: 6px; height: 6px; border-radius: 50%; background: var(--text-muted); }
      .points [data-tone='problem']::before { background: var(--danger); }
      .points .verdict-line:only-child { padding-left: 0; }
      .points .verdict-line:only-child::before { display: none; }
      .sent { max-width: 72ch; margin: 6px 0 0; padding: 8px 12px; border-radius: var(--radius-control); background: var(--surface-0); color: var(--text-primary); font-size: 0.9375rem; line-height: 1.5; white-space: pre-wrap; overflow-wrap: anywhere; }
      .reason { white-space: pre-line; overflow-wrap: anywhere; }
      .reason code { padding: 1px 4px; border-radius: var(--radius-tag); background: var(--surface-0); font-family: var(--font-mono); font-size: 0.875em; }
      .verdict app-button { margin-top: 10px; }
      .command { display: block; max-width: 72ch; box-sizing: border-box; margin: 8px 0; padding: 8px 12px; border: 1px solid var(--border-hairline); border-radius: var(--radius-tag); background: var(--surface-sunken); font-family: var(--font-mono); font-size: 0.8125rem; overflow-wrap: anywhere; }

      .said { max-width: 66ch; --excerpt-lines: 4; }
      .prose { display: block; min-width: 0; color: var(--text-primary); font-size: 0.9375rem; line-height: 1.65; }
      /* The agent's own headings stay below the page's. */
      .prose ::ng-deep :is(h1, h2, h3) { margin: 1.25em 0 0.4em; font-size: 0.9375rem; }
      .prose ::ng-deep > :first-child { margin-top: 0; }
      .prose ::ng-deep > :last-child { margin-bottom: 0; }
      .prose ::ng-deep :is(ul, ol) { padding-left: 1.25em; }
      .quiet { color: var(--text-secondary); font-size: 0.8125rem; line-height: 1.5; }
      .quiet strong { font-weight: 600; color: var(--text-primary); }

      .checks { margin: 0; padding: 0; list-style: none; }
      .check { display: grid; grid-template-columns: 22px minmax(0, 1fr); gap: 10px; padding: 10px 0; border-top: 1px solid var(--border-hairline); }
      .check:first-child { border-top: 0; }
      .check-mark { height: 1.3125rem; color: var(--text-muted); font-size: 1.25rem; line-height: 1.3125rem; }
      .check[data-status='passed'] .check-mark { color: var(--success); }
      .check[data-status='failed'] .check-mark { color: var(--danger); }
      .check-title { font-size: 0.9375rem; line-height: 1.4; }
      .check[data-status='failed'] .check-title { font-weight: 600; }
      .check-status { margin-left: 8px; color: var(--text-muted); font-size: 0.8125rem; }
      .check-detail { margin-top: 2px; color: var(--text-secondary); font-size: 0.8125rem; line-height: 1.5; }
      .check-links { display: flex; flex-wrap: wrap; gap: 2px 14px; margin-top: 2px; }
      .stale { color: var(--text-secondary); font-size: 0.875rem; line-height: 1.5; }
      .stale .link { margin-left: 6px; font-size: inherit; }
      .link { padding: 0; border: 0; background: none; min-height: 28px; color: color-mix(in srgb, var(--accent-color) 65%, var(--text-primary)); font: inherit; font-size: 0.8125rem; text-align: left; text-decoration: underline; text-decoration-thickness: 1px; text-underline-offset: 3px; cursor: pointer; }
      .link:focus-visible { outline: 2px solid var(--accent-color); outline-offset: 2px; border-radius: var(--radius-tag); }

      .folds { margin-bottom: -11px; }
      .fold { border-top: 1px solid var(--border-hairline); }
      .fold summary, .fold--flat { display: flex; flex-wrap: wrap; align-items: baseline; gap: 2px 8px; padding: 11px 0; list-style: none; }
      .fold summary { cursor: pointer; }
      .fold summary::-webkit-details-marker { display: none; }
      .fold summary:hover h3 { text-decoration: underline; text-decoration-thickness: 1px; text-underline-offset: 3px; }
      .fold summary:focus-visible { outline: 2px solid var(--accent-color); outline-offset: 2px; border-radius: var(--radius-tag); }
      .fold summary app-icon { align-self: center; color: var(--text-muted); }
      .fold[open] summary app-icon { transform: rotate(90deg); }
      .fold--flat { padding-left: 22px; }
      .fold-counts { display: flex; flex-wrap: wrap; gap: 0 14px; margin-left: 8px; color: var(--text-secondary); font-size: 0.875rem; font-variant-numeric: tabular-nums; }
      .fold-counts [data-tone='problem'] { color: color-mix(in srgb, var(--danger) 65%, var(--text-primary)); font-weight: 600; }
      .fold-body { max-width: 76ch; padding: 0 0 16px 22px; }

      .ways { display: flex; flex-direction: column; gap: 14px; margin: 0; }
      .way { display: grid; grid-template-columns: 128px minmax(0, 1fr); gap: 4px 16px; align-items: baseline; }
      .way dt { color: var(--text-secondary); font-size: 0.875rem; }
      .way dd { min-width: 0; margin: 0; }
      .way dd.links { margin-left: -10px; }
      .ways:empty { display: none; }

      .links { display: flex; flex-wrap: wrap; gap: 2px 6px; margin-left: -10px; }
      .links app-button ::ng-deep .app-button__btn { font-size: 0.8125rem; }
      .links app-icon { margin-right: 6px; }
      .links + .quiet, .quiet + .links { margin-top: 2px; }
      .link-state { margin-left: 4px; color: var(--text-muted); font-weight: 400; }
      .link-state[data-state='open'], .link-state[data-state='merged'] { color: var(--success); }
      .review-state { color: var(--text-secondary); font-size: 0.9375rem; line-height: 1.5; }
      .findings { display: flex; flex-direction: column; gap: 8px; margin: 8px 0 0; padding: 0; list-style: none; font-size: 0.9375rem; line-height: 1.5; }
      .findings strong { font-weight: 600; }
      .findings strong[data-blocking] { color: color-mix(in srgb, var(--danger) 65%, var(--text-primary)); }
      .meta { display: flex; flex-direction: column; align-items: flex-start; gap: 6px; color: var(--text-secondary); font-size: 0.8125rem; }
      .meta-id { display: flex; flex-direction: column; max-width: 100%; }
      .workspace-contract.warning { color: color-mix(in srgb, var(--warning) 55%, var(--text-primary)); }

      .dock { position: sticky; z-index: 2; bottom: 0; flex: none; border-top: 1px solid var(--border-color); background: var(--panel-bg); }
      .dock-inner { display: flex; align-items: center; gap: 16px; box-sizing: border-box; max-width: 1440px; min-height: 58px; margin: 0 auto; padding: 10px 32px; }
      .labels { display: grid; justify-items: center; }
      .labels > * { grid-area: 1 / 1; }
      .labels > .unused { visibility: hidden; }
      .dock-actions { display: flex; flex: none; flex-wrap: wrap; justify-content: flex-end; gap: 8px; }
      .feedback { display: flex; flex: 1; flex-direction: column; gap: 10px; min-width: 0; }
      .dock-note { flex: 1; color: var(--text-muted); font-size: 0.8125rem; }
      .dock-note--must { color: var(--text-primary); font-size: 0.875rem; }
      .dock-note--must .link { margin-left: 6px; font-size: inherit; }
      .message { color: color-mix(in srgb, var(--success) 65%, var(--text-primary)); font-size: 0.875rem; }
      /* Actions sit right; what was just done, and going on from it, left:
         the app's toasts come up over the right corner. */
      .dock-inner > .dock-actions { margin-left: auto; }
      .message:focus { outline: none; }
      .message.error { color: color-mix(in srgb, var(--danger) 65%, var(--text-primary)); }
      .dock-inner--open { flex-wrap: wrap; }

      /* A low window: the work still starts on the first screen. */
      @media (max-height: 800px) {
        .result { gap: 14px; padding-top: 14px; }
        .part { gap: 10px; }
        .part--result, .part--next { padding-top: 14px; }
        .outcome-main { gap: 8px; }
        .byline { margin-top: 4px; }
      }
      /* Too low for a bar over the page (a phone on its side, a large zoom):
         it stays in its own place, below the result. */
      @media (max-height: 480px) {
        .scroll { scroll-padding-bottom: 0; }
        .dock { position: static; }
      }
      @container result (max-width: 860px) {
        /* A wide table scrolls by itself instead of breaking its words apart. */
        .prose ::ng-deep table { display: block; overflow-x: auto; }
        .prose ::ng-deep :is(th, td) { overflow-wrap: normal; }
        .link { min-height: 36px; }
      }
      @container result (max-width: 1000px) {
        .result { padding: 24px 20px 32px; }
        .dock-inner { padding: 10px 20px; }
      }
      @container result (max-width: 560px) {
        .result { gap: 16px; padding: 14px 14px 24px; }
        .part--result, .part--next { padding-top: 16px; }
        .said { --excerpt-lines: 3; }
        .verdict { gap: 10px; }
        .verdict-mark { width: 32px; height: 32px; }
        .verdict-line { font-size: 0.875rem; }
        .title { font-size: 1.375rem; }
        .way { grid-template-columns: minmax(0, 1fr); }
        .fold-counts { flex-basis: 100%; margin-left: 22px; }
        .dock-inner { flex-direction: column; align-items: stretch; gap: 8px; min-height: 0; padding: 8px 14px; }
        .dock-actions:has(> :nth-child(3)) > :last-child { flex-basis: 100%; }
        .dock-inner > .dock-actions { margin-left: 0; }
        .dock-actions app-button { flex: 1; }
        /* Here the buttons share the width; reserving the widest label would stack them. */
        .labels > .unused { display: none; }
        .dock-actions app-button ::ng-deep .app-button__btn { width: 100%; }
        /* Only what the buttons do not say by themselves. */
        .dock-note:not(.dock-note--must, .dock-note--ways) { display: none; }
      }
    `,
  ],
})
export class JobReviewComponent {
  private readonly api = inject(ApiService);
  private readonly data = inject(DataService);
  private readonly users = inject(UserService);
  private readonly transloco = inject(TranslocoService);
  private readonly router = inject(Router);
  private readonly destroyRef = inject(DestroyRef);
  private readonly host = inject(ElementRef);
  private readonly capabilities = inject(CapabilitiesService);
  private readonly toast = inject(AppToastService);
  private readonly artifacts = inject(JobArtifactService);
  private readonly drafts = inject(JobFeedbackDrafts);
  private readonly fileDownload = inject(WorkspaceFileDownloadService);

  private readonly contents = inject(JobResultContentService);
  private readonly desk = viewChild(JobResultDeskComponent);
  private readonly scroller = viewChild<ElementRef<HTMLElement>>('scroller');
  private readonly dock = viewChild<ElementRef<HTMLElement>>('dock');
  private readonly deskElement = viewChild(JobResultDeskComponent, {read: ElementRef});

  /** The decision reached the server: the queue around this panel changed. */
  readonly decided = output<string>();
  /** Another job is waiting: after a decision the page offers to go on to it. */
  readonly hasNext = input(false);
  readonly openNext = output<void>();

  readonly currentJobId = this.data.currentJobId;
  readonly job = signal<Job | null>(null);
  /** The caller's projects by ID, for the byline. */
  private readonly projectNames = signal<ReadonlyMap<string, string>>(new Map());
  /** The caller's role in each of their projects, for `canChange`. */
  private readonly projectRoles = signal<ReadonlyMap<string, ProjectMemberRole>>(new Map());
  /** Whether this page offers the actions that change the job (a project
   *  viewer reads; see `mayChangeJob`). */
  readonly canChange = computed(() => {
    const job = this.job();
    if (!job) return true;
    return mayChangeJob(job, this.users.currentUser(), (id) => this.projectRoles().get(id));
  });
  readonly repositoryDatasources = signal<Datasource[]>([]);
  readonly pullRequestStatus = signal<PullRequestStatus | null>(null);
  readonly pullRequestStatusUnavailable = signal(false);
  readonly pullRequest = computed(() => pullRequestFromJob(this.job()));
  readonly sourceRepository = computed(() =>
    selectDeliveryRepository(this.repositoryDatasources(), this.pullRequest()),
  );
  readonly sourceRepositoryUrl = computed(() =>
    repositoryWebUrl(this.sourceRepository()?.connection_url),
  );
  readonly deliveryBranch = computed(() => this.pullRequest()?.head || null);
  readonly deliveryForge = computed(
    () => this.pullRequest()?.forge || this.sourceRepository()?.config?.forge || null,
  );
  readonly deliveryBranchUrl = computed(() =>
    repositoryBranchUrl(
      this.sourceRepository()?.connection_url,
      this.deliveryBranch(),
      this.deliveryForge(),
    ),
  );

  workspaceContractSummary(): string {
    return formatWorkspaceContractSummary(this.job(), this.transloco);
  }

  workspaceContractWarns(): boolean {
    return warnsForWorkspaceContract(this.job());
  }

  workspaceContractTitle(): string {
    return formatWorkspaceContractTitle(this.job(), this.transloco);
  }
  readonly frozenData = signal<FrozenJobData | null>(null);
  /** Whether it is known what a waiting job waits for: a decision or a pause. */
  readonly frozenLoaded = signal(false);
  readonly result = signal<JobResult | null>(null);
  readonly resultLoaded = signal(false);
  readonly resultFailed = signal(false);
  /** Someone pressed "Try again", and what came of it. */
  readonly retrying = signal(false);
  readonly retryFailed = signal(false);
  readonly feedbackOpen = signal(false);
  /** What was just sent, so the page still says what was asked for. */
  readonly sentFeedback = signal<string | null>(null);
  private focusTitle = false;
  /** Said to a screen reader when the page changes under it. */
  readonly announcement = signal('');
  private announceNext = false;
  /** The read of the job whose result has answered. */
  private resultOf = 0;
  /** The job `feedbackText` is about. */
  private draftFor: string | null = null;
  /** The latest read of the job: a slower earlier one must not undo it. */
  private reading = 0;

  readonly phase = computed(() => resultPhase(this.job()?.status));
  /** The two stops that are not a result: a pause between phases, a needed VM. */
  readonly freezeType = computed(() => {
    if (this.waitsFor() === 'decision') return 'vm_upgrade_required';
    const type = this.phase() === 'waiting' ? this.frozenData()?.freeze_type : null;
    return type === 'phase_boundary' || type === 'vm_upgrade_required' ? type : null;
  });
  /** What the agent wanted to run when it stopped for a VM. */
  readonly stopCommand = computed(() => {
    const command = this.frozenData()?.command ?? asRecord(this.job()?.freeze_data)?.['command'];
    return typeof command === 'string' ? command : null;
  });
  readonly underway = computed(() => this.phase() === 'working' || this.phase() === 'checking');
  readonly settled = computed(
    () => this.resultLoaded() && (this.phase() !== 'waiting' || this.frozenLoaded()),
  );
  /** Set once everything the page opens with is there, so that it appears as
   *  a whole, with the right decision; a re-read then replaces it in place. */
  private readonly opened = signal(false);
  readonly diffPending = computed(
    () => this.phase() === 'waiting' && this.job()?.diff_status === 'pending',
  );
  readonly opening = computed(
    () => this.isLoading() || (!!this.job() && !this.opened() && !this.diffPending()),
  );
  /** The result this page shows. A job that pauses in a later round still has
   *  its earlier one, which is not what the pause is about. */
  readonly handedIn = computed(() =>
    this.settled() && !this.freezeType() ? this.result() : null,
  );
  /** A job nobody named is called by its task text; its first line is the title. */
  readonly title = computed(() => jobHeading(this.job()) || this.job()?.id.slice(0, 8) || '');
  /** Why it stopped or does not go on, in parts. A Resume clears the old one. */
  readonly reason = computed(() => {
    const reason = this.holdUnknown() ? null : statedReason(this.job());
    if (!reason || (this.notDone() && repeatsSummary(reason, this.summary()))) return [];
    return codeSpans(reason);
  });
  readonly failed = computed(() => this.job()?.status === 'failed');
  /**
   * Who holds a paused job, which its progress says. Null: not known yet;
   * without `held_by` the answer did not come.
   */
  private readonly hold = signal<JobHold | null>(null);
  private readonly standing = computed(() => {
    const job = this.job();
    return job && {...job, ...this.hold()};
  });
  private readonly paused = computed(() => !!this.job() && effectiveJobStatus(this.job()) === 'paused');
  readonly holdUnknown = computed(() => this.paused() && this.hold() === null);
  /** What a paused job waits for; null for any other. */
  readonly waitsFor = computed(() => this.paused() && this.hold() ? pausedWait(this.standing()!) : null);
  readonly badgeKey = computed(() => jobBadgeKey(this.standing()));
  readonly waitCopy = computed(() => (this.waitsFor() ? pausedCopy(this.standing()!) : null));
  readonly stoppedParent = computed(() => (this.waitsFor() === 'parent' ? this.hold()!.held_by_job_id : null));
  /** The wait for its VM, as the jobs list shows it, unless something else stops the job. */
  readonly vmWait = computed(() => {
    const creation = this.waitsFor() && !heldCopy(this.standing()) ? this.job()!.vm_creation : null;
    return creation?.wait ? creation : null;
  });
  readonly hasWhy = computed(() => !!this.vmWait() || !!this.waitCopy() || this.reason().length > 0);
  /** A job that stopped can go on, by the rules of the jobs list. */
  readonly restartable = computed(() => !this.holdUnknown() && canResumeFromJobsList(this.standing()));
  readonly takesFeedback = computed(() => canResumeJob(this.job()));
  /** The stop of a phase stays on a job that was cancelled there: the server
   *  then lets it go on only with feedback. */
  readonly needsFeedback = computed(
    () => this.restartable() && asRecord(this.job()?.freeze_data)?.['freeze_type'] === 'phase_boundary',
  );
  /** A job keeps the settings it was created with, so a failed one that needs
   *  others starts over as a new job. */
  readonly startsOver = computed(() => this.failed() && !!this.job()?.description?.trim());
  readonly task = computed(() => taskText(this.job()?.description, this.title()));
  readonly expert = computed(() => this.job()?.expert_display_name?.trim() || null);
  readonly projectName = computed(() => {
    const id = this.job()?.project_id;
    return id ? (this.projectNames().get(id) ?? null) : null;
  });
  readonly items = computed<DeskItem[]>(() => {
    const result = this.handedIn();
    return result ? deskItems(result) : [];
  });
  /** The agent itself says it could not do the task. A waiting job's freeze
   *  data says it even when its result cannot be read. */
  readonly notDone = computed(() => {
    if (this.underway()) return false;
    const waits = this.phase() === 'waiting' && this.frozenData()?.task_status === 'could_not_do';
    return waits || !!this.handedIn()?.verdict.reasons.some((reason) => reason.code === 'could_not_do');
  });
  /** The verdict of the result on this page, null without one. */
  readonly verdictState = computed(() => {
    const result = this.handedIn();
    if (!result) return null;
    return this.notDone() ? 'problem' : result.verdict.state;
  });
  /** Whether the headline names what stands against the result. */
  readonly namesProblems = computed(
    () => this.verdictState() === 'problem' && (this.phase() === 'waiting' || this.phase() === 'done'),
  );
  private readonly translation = toSignal(this.transloco.selectTranslation(), {initialValue: null});
  readonly headline = computed(() => {
    this.translation();
    const said = (key: string, params = {}) => this.transloco.translate(key, params);
    const result = this.handedIn();
    if (!result || !this.namesProblems()) return said(this.verdictTitle());
    const lang = this.transloco.getActiveLang();
    const parts = this.notDone() ? [COULD_NOT_DO_PART] : headlineParts(result, lang);
    if (!parts.length) return said(this.verdictTitle());
    const texts = parts.map(({key, params}) => said(`jobResult.${key}`, params));
    return this.phase() === 'done'
      ? said('jobResult.headline.done', {problems: listed(texts, lang)})
      : headline(texts, lang, `${parts[0].params['names'] ?? ''}`);
  });
  /** How many things stand against the result, by the server's count. */
  readonly problems = computed(() => {
    const result = this.handedIn();
    return (result && problemCount(result)) || (this.notDone() ? 1 : 0);
  });
  private readonly lines = computed(() => {
    const result = this.handedIn();
    return result
      ? verdictLines(result, this.transloco.getActiveLang(), this.pullRequest()?.number)
      : [];
  });
  /** What to look at, one by one, and what is only said. */
  readonly points = computed(() => this.lines().filter((line) => line.tone !== 'plain'));
  readonly facts = computed(() => this.lines().filter((line) => line.tone === 'plain'));
  readonly hasRows = computed(() => {
    const result = this.handedIn();
    return !!(result?.checks.length || result?.review || result?.citations || this.notes());
  });
  readonly checkRow = computed(() => checkCounts(this.handedIn()?.checks ?? []));
  readonly reviewRow = computed(() => {
    const review = this.handedIn()?.review;
    return review ? reviewCounts(review) : [];
  });
  /**
   * The pull request that stands in the way of an approval, by its live state.
   * The server refuses to complete a job whose pull request is not merged,
   * unless the caller holds the grant for it.
   */
  readonly mergeFirst = computed(() => {
    const live = this.pullRequestStatus()?.state;
    if (!live || live === 'merged' || this.phase() !== 'waiting' || this.freezeType()) return null;
    return this.capabilities.mayCompleteUnmergedPr() ? null : live;
  });
  /** What the page recommends, as its main button: what the verdict says, and
   *  nothing when there is too little to judge by or approving is refused. */
  readonly advice = computed(() => {
    const state = this.verdictState();
    if (state === 'problem') return 'changes';
    return state === 'ready' && !this.mergeFirst() ? 'approve' : null;
  });
  /** Approving against the verdict, or without having seen the result. */
  private readonly approvesAnyway = computed(
    () => this.advice() === 'changes' || (this.resultFailed() && !this.handedIn()),
  );
  readonly verdictTitle = computed(() =>
    this.phase() === 'working' && this.sentFeedback()
      ? 'jobResult.verdict.sentBack'
      : verdictTitleKey(this.phase(), this.verdictState() ?? 'look'),
  );
  readonly verdictIcon = computed(() => {
    if (this.underway()) return 'hourglass_empty';
    switch (this.verdictState()) {
      case 'ready':
        return 'check';
      case 'problem':
        return 'close';
      default:
        return 'priority_high';
    }
  });
  readonly summary = computed(() => this.handedIn()?.summary || this.frozenData()?.summary || null);
  readonly summaryLead = computed(() => summaryLead(this.summary() ?? ''));
  /** Another text starts cut again. */
  readonly taskOpen = linkedSignal<string | null, boolean>({source: this.task, computation: () => false});
  readonly summaryOpen = linkedSignal<string | null, boolean>({source: this.summary, computation: () => false});
  protected readonly taskLead = taskLead;
  readonly notes = computed(() => this.handedIn()?.notes || this.frozenData()?.notes || null);
  readonly isLoading = signal(false);
  readonly isApproving = signal(false);
  readonly isResuming = signal(false);
  readonly isUpgrading = signal(false);
  readonly resultMessage = signal<string | null>(null);
  readonly resultIsError = signal(false);
  /** After a decision, and only once the job is known to wait no longer. */
  readonly offersNext = computed(
    () => this.hasNext() && !!this.resultMessage() && !this.resultIsError() && this.phase() !== 'waiting',
  );
  /** What the bar says beside its buttons. */
  readonly noteKey = computed(() => {
    if (this.needsFeedback()) return 'noteFeedback';
    if (this.restartable()) return this.startsOver() ? 'noteFailed' : 'noteEnded';
    if (this.freezeType()) return 'noteStop';
    const problems = this.problems();
    return problems ? `noteProblem_${problems === 1 ? 'one' : 'other'}` : 'note';
  });
  readonly confirmingApprove = signal(false);
  readonly approveLabel = computed(() => {
    if (this.isApproving()) return 'jobReview.actions.approving';
    if (this.confirmingApprove()) return 'jobReview.actions.confirmApprove';
    return this.approvesAnyway() ? 'jobResult.decision.approveAnyway' : 'jobReview.actions.approve';
  });
  readonly approveLabels = computed(() => [
    this.approvesAnyway() ? 'jobResult.decision.approveAnyway' : 'jobReview.actions.approve',
    'jobReview.actions.confirmApprove',
    'jobReview.actions.approving',
  ]);
  readonly ideLoading = signal(false);
  /** The job is finished and its files could not be saved: its workspace is kept. */
  readonly unsaved = computed(() => {
    const lifecycle = this.job()?.workspace_lifecycle;
    return lifecycle?.state === 'unsaved' ? lifecycle : null;
  });
  /** A Resume was refused because of those files; this sends it again and gives them up. */
  readonly unsavedResume = signal<(() => void) | null>(null);
  readonly isExportingToCloud = signal(false);
  /** The outbox affordance this job offers (core/util/job-cloud). */
  /** Unknown counts as yes: the server decides what it copies. */
  readonly hasDeliverables = computed(
    () => !this.freezeType() && this.handedIn()?.deliverables.length !== 0,
  );
  readonly cloudAction = computed(() => {
    const job = this.job();
    return job ? jobCloudAction(job) : 'none';
  });
  /** What the latest copy into the job's outbox did. */
  readonly outbox = computed(() => jobOutboxRecord(this.job()?.context));
  readonly noProjectFolderChanges = noProjectFolderChanges;
  /** Why a reviewed project folder copy has no diff, as the completion
   *  capture recorded it. */
  readonly projectFolderCopyKey = computed(() => {
    switch (checkoutCaptureState(this.job()?.context)) {
      case 'no_changes':
        return 'jobReview.projectFolder.noChanges';
      case 'no_baseline':
        return 'jobReview.projectFolder.noBaseline';
      case 'head_unreadable':
        return 'jobReview.projectFolder.headUnreadable';
      default:
        return 'jobReview.projectFolder.nothingToReview';
    }
  });
  readonly reviewSessionLoading = signal(false);
  private readonly maxIdePollAttempts = 100;
  private idePollAttempts = 0;
  private confirmTimeout: ReturnType<typeof setTimeout> | null = null;
  private lastApproveClick = -Infinity;
  private idePollingInterval: ReturnType<typeof setInterval> | null = null;
  /** The tab that waits for the IDE of this job's VM. */
  private vmIdeTab: VmIdeTab | null = null;

  feedbackText = '';

  constructor() {
    // The way on appears once the queue and the job have both answered, in
    // either order: it takes the focus from the message before it.
    effect(() => {
      if (this.offersNext()) this.focusSoon('[data-testid="review-next"] button', '.dock');
    });
    effect((onCleanup) => {
      const dock = this.dock()?.nativeElement;
      const scroller = this.scroller()?.nativeElement;
      if (!dock || !scroller) return;
      const observer = new ResizeObserver(() =>
        scroller.style.setProperty('--dock-height', `${dock.offsetHeight}px`),
      );
      observer.observe(dock);
      onCleanup(() => observer.disconnect());
    });
    const following = setInterval(() => this.follow(), FOLLOW_MS);
    // Merged in another tab: whoever comes back need not refresh.
    const onReturn = () => {
      const job = this.job();
      if (job && !document.hidden && this.mergeFirst()) this.loadPullRequestStatus(job.id);
    };
    document.addEventListener('visibilitychange', onReturn);
    this.destroyRef.onDestroy(() => {
      document.removeEventListener('visibilitychange', onReturn);
      this.keepDraft();
      if (this.idePollingInterval) clearInterval(this.idePollingInterval);
      this.vmIdeTab?.abandon();
      clearInterval(following);
    });
    this.api.getProjects().subscribe((projects) => {
      this.projectRoles.set(projectRoles(projects));
      this.projectNames.set(new Map((projects ?? []).map((project) => [project.id, project.name])));
    });
    // Only the selection drives this: `loadJob` reads the job it replaces, and
    // tracking that would make every loaded job load itself again.
    effect(() => {
      const jobId = this.currentJobId();
      untracked(() => this.open(jobId));
    });
  }

  /** What is being written stays with its job, unless it was cancelled. */
  private keepDraft(): void {
    if (!this.draftFor) return;
    if (this.feedbackOpen() && this.feedbackText.trim()) this.drafts.set(this.draftFor, this.feedbackText);
    else this.drafts.delete(this.draftFor);
  }

  private open(jobId: string | null): void {
    this.keepDraft();
    this.vmIdeTab?.abandon();
    // The first job is read with the page; a title that takes the focus is read then.
    this.announceNext = !!this.draftFor && !this.focusTitle;
    this.announcement.set('');
    this.draftFor = jobId;
    this.feedbackText = (jobId && this.drafts.get(jobId)) || '';
    this.feedbackOpen.set(!!this.feedbackText);
    this.sentFeedback.set(null);
    this.confirmingApprove.set(false);
    this.unsavedResume.set(null);
    this.contents.reset(jobId);
    this.job.set(null);
    this.hold.set(null);
    this.result.set(null);
    this.resultLoaded.set(false);
    this.resultFailed.set(false);
    this.retrying.set(false);
    this.retryFailed.set(false);
    this.opened.set(false);
    this.frozenData.set(null);
    this.frozenLoaded.set(false);
    this.resultMessage.set(null);
    // A request for the job before may still be out; it is not this job's.
    for (const busy of [this.isApproving, this.isResuming, this.isUpgrading, this.isExportingToCloud]) {
      busy.set(false);
    }
    this.repositoryDatasources.set([]);
    this.pullRequestStatus.set(null);
    this.pullRequestStatusUnavailable.set(false);
    this.reading += 1;
    if (jobId) this.loadJob();
  }

  /**
   * The diff child applied or discarded the changes. Either way the job is
   * complete now, and the diff gives way to the result.
   */
  onDiffResolved(decision: 'accepted' | 'rejected'): void {
    const jobId = this.currentJobId();
    if (!jobId) return;
    this.resultMessage.set(
      this.transloco.translate(
        decision === 'accepted' ? 'jobReview.messages.approved' : 'toasts.jobs.diffRejected',
      ),
    );
    this.resultIsError.set(false);
    this.decided.emit(jobId);
    this.loadJob();
  }

  /** An open page keeps up with a job that runs, up to the next result, and
   *  with what a job that starts, or starts again, waits for. */
  private follow(): void {
    const job = this.job();
    if (!job || !this.underway() || document.hidden) return;
    // That a paused job is not held any more, or its parent goes on, is not in the job.
    const progress = job.status === 'paused' ? this.api.getJobProgress(job.id) : of(null);
    forkJoin([this.api.getJob(job.id), progress]).subscribe(([now, progress]) => {
      if (!now || this.job() !== job) return;
      const stands = (at: Job, hold: JobHold | null) => {
        const standing = {...at, ...hold};
        return [at.status, statedReason(at), pausedWait(standing), pausedCopy(standing)?.key, hold?.held_by_job_id].join();
      };
      if (stands(now, progress ? holdOf(progress) : this.hold()) === stands(job, this.hold())) return;
      if (resultPhase(now.status) !== this.phase()) {
        // The message goes, and the way on beside it: whoever stood there is
        // taken to the top, where the new state is.
        if (this.dock()?.nativeElement.contains(document.activeElement)) {
          (this.host.nativeElement as HTMLElement).querySelector<HTMLElement>('.title')?.focus({preventScroll: true});
        }
        this.resultMessage.set(null);
        this.decided.emit(job.id);
        this.announceNext = true;
      }
      this.loadJob();
    });
  }

  /** Someone asked for the latest state: what was just done is old news. */
  refresh(): void {
    this.resultMessage.set(null);
    this.loadJob();
  }

  /**
   * Read the job and its result. A re-read of the job already on screen (after
   * a decision, an export, the page's refresh) replaces it in place: no
   * spinner, and the message about what was just done stays.
   */
  loadJob(): void {
    const jobId = this.currentJobId();
    if (!jobId) return;
    const read = ++this.reading;

    const known = this.job()?.id === jobId;
    if (!known) this.isLoading.set(true);

    this.api.getJob(jobId).subscribe((job) => {
      if (read !== this.reading) return;
      this.isLoading.set(false);
      if (!job && known) {
        this.resultFailed.set(true);
        return;
      }
      this.job.set(job);
      if (!job) return;

      if (job.status === 'paused') this.loadHold(jobId);
      else this.hold.set(null);

      this.loadRepositoryDatasources(jobId);
      if (this.pullRequest()) this.loadPullRequestStatus(jobId);
      this.loadResult();
      if (job.status === 'pending_review') {
        this.loadFrozenData(jobId);
      } else {
        this.frozenData.set(null);
        this.frozenLoaded.set(false);
      }
    });
  }

  /** The request for a VM is answered in the inbox, as the jobs list leads there. */
  openRequest(): void {
    const request = this.job()?.pending_approval_request_id;
    void this.router.navigate(['/inbox'], {queryParams: request ? {sudo: request} : undefined});
  }

  openParent(): void {
    void this.router.navigate(['/jobs/review'], {queryParams: {job: this.stoppedParent()}});
  }

  /** An answer that does not come leaves the job as paused, which offers more. */
  private loadHold(jobId: string): void {
    const read = this.reading;
    this.api.getJobProgress(jobId).subscribe((progress) => {
      if (read !== this.reading) return;
      this.hold.set(progress ? holdOf(progress) : {});
    });
  }

  loadResult(): void {
    const jobId = this.currentJobId();
    if (!jobId) return;
    const read = this.reading;
    this.api.getJobResult(jobId).pipe(timeout(RESULT_TIMEOUT_MS)).subscribe({
      next: (result) => {
        if (read !== this.reading) return;
        // A new round hands in the same paths, and so the same IDs.
        const shown = this.result();
        const same =
          !!result.revision &&
          result.revision === shown?.revision &&
          result.recorded_at === shown.recorded_at;
        if (shown && !same) this.contents.reset(jobId);
        this.result.set(result);
        this.resultFailed.set(false);
        this.loadedResult(true);
      },
      error: (error: {status?: number}) => {
        if (read !== this.reading) return;
        // 404 is an answer: the job has not handed anything in.
        const none = error?.status === 404;
        if (none) this.result.set(null);
        this.resultFailed.set(!none);
        this.loadedResult(none);
      },
    });
  }

  private loadedResult(answered: boolean): void {
    this.retryFailed.set(!answered && this.retrying());
    if (this.retryFailed()) this.focusSoon('[data-testid="result-retry"] button', '.verdict');
    this.retrying.set(false);
    this.resultLoaded.set(true);
    this.resultOf = this.reading;
    this.reveal();
  }

  /** What failed stays on the page until there is an answer. */
  retry(): void {
    this.retrying.set(true);
    this.loadResult();
  }

  private reveal(): void {
    if (!this.settled()) return;
    if (this.announceNext && this.resultOf === this.reading) {
      this.announceNext = false;
      const verdict = this.handedIn() ? this.headline() : '';
      this.announcement.set([this.title(), verdict].filter(Boolean).join('. '));
    }
    if (this.opened()) return;
    this.opened.set(true);
    if (this.focusTitle) {
      this.focusTitle = false;
      this.focusSoon('.title');
    }
  }

  private loadFrozenData(jobId: string): void {
    const read = this.reading;
    this.api.getFrozenJobData(jobId).subscribe((data) => {
      if (read !== this.reading) return;
      this.frozenData.set(data as FrozenJobData | null);
      this.frozenLoaded.set(true);
      this.reveal();
    });
  }

  checkIcon(status: JobResultCheckStatus): string {
    return status === 'passed' ? 'check' : status === 'failed' ? 'close' : 'remove';
  }

  evidenceOf(check: JobResultCheck): DeskItem[] {
    return this.items().filter((item) => check.evidence_ids.includes(item.id));
  }

  /** Put an item in the viewer from further down the page. */
  showItem(id: string): void {
    this.desk()?.select(id);
    (this.deskElement()?.nativeElement as HTMLElement | undefined)?.scrollIntoView({
      behavior: scrollBehavior(),
      block: 'center',
    });
  }

  openFeedback(): void {
    this.confirmingApprove.set(false);
    this.feedbackOpen.set(true);
    this.focusSoon('.feedback textarea');
  }

  closeFeedback(): void {
    this.feedbackOpen.set(false);
    this.focusSoon('[data-testid="review-request-changes"] button');
  }

  /** Go on to the next waiting job; its title takes the focus this button had. */
  goOn(): void {
    this.focusTitle = true;
    this.openNext.emit();
  }

  /** Move the focus to something the next render brings, so it is never lost
   *  with the control that was used. Someone who moved it out of `area`
   *  meanwhile, to type somewhere else, keeps it. What takes it is in sight
   *  already, and scrolling to it would stop the page on its way to the top. */
  private focusSoon(selector: string, area?: string): void {
    setTimeout(() => {
      const host = this.host.nativeElement as HTMLElement;
      const active = document.activeElement;
      const within = area ? host.querySelector(area) : host;
      if (active && active !== document.body && !within?.contains(active)) return;
      host.querySelector<HTMLElement>(selector)?.focus({preventScroll: true});
    });
  }

  private loadRepositoryDatasources(jobId: string): void {
    this.api.getJobDatasources(jobId).subscribe((datasources) => {
      if (this.currentJobId() !== jobId) return;
      this.repositoryDatasources.set(datasources.filter((item) => item.type === 'repository'));
    });
  }

  private loadPullRequestStatus(jobId: string): void {
    this.api.getJobPullRequestStatus(jobId).subscribe((status) => {
      if (this.currentJobId() !== jobId) return;
      this.pullRequestStatus.set(status);
      this.pullRequestStatusUnavailable.set(status === null);
    });
  }

  getJobWorkspaceUrl(): string | null {
    const currentJob = this.job();
    return currentJob ? jobWorkspaceUrl(currentJob, environment.giteaUrl) : null;
  }

  openJobWorkspace(): void {
    const currentJob = this.job();
    if (!currentJob) return;
    const url = this.getJobWorkspaceUrl();
    if (!url) return;
    this.api.ensureWorkspaceAccess(currentJob.id).subscribe(() => {
      window.open(url, '_blank');
    });
  }

  /** Save one of the job's files that its text links to. */
  downloadFile(path: string): void {
    const jobId = this.job()?.id;
    if (jobId) void this.fileDownload.downloadFromJob(jobId, deliverableFilePath(path) ?? path);
  }

  openExternal(url: string): void {
    const safeUrl = safeHttpUrl(url);
    if (safeUrl) window.open(safeUrl, '_blank', 'noopener');
  }

  reviewInSession(): void {
    const jobId = this.currentJobId();
    if (!jobId || this.reviewSessionLoading()) return;

    this.reviewSessionLoading.set(true);
    this.resultMessage.set(null);
    this.resultIsError.set(false);
    this.api.createJobReviewSession(jobId).subscribe((result) => {
      this.reviewSessionLoading.set(false);
      if (this.currentJobId() !== jobId) return;
      if (!result?.thread_id) {
        this.resultMessage.set(
          this.transloco.translate('jobReview.messages.reviewSessionFailed'),
        );
        this.resultIsError.set(true);
        return;
      }
      void this.router.navigate(['/sessions', result.thread_id]);
    });
  }

  hasSnapshot(): boolean {
    const currentJob = this.job();
    if (!currentJob) return false;
    // Hide IDE on subjobs — they share the parent's workspace
    if (currentJob.parent_job_id) return false;
    // A VM job's lifecycle offers the IDE. A container job has a lifecycle
    // state too, so the tier comes from the contract, never from the state.
    if (
      jobRunsInVm(currentJob) &&
      currentJob.workspace_lifecycle &&
      currentJob.workspace_lifecycle.state !== 'unsupported'
    ) return true;
    // Show IDE button if: live VM, snapshot available, or has Gitea repo
    if (currentJob.status === 'processing') return true;
    // context is JSONB and may arrive as a raw JSON string, so it must be
    // coerced before indexing — a direct index compiles and then silently
    // yields undefined, which here quietly hid the IDE button for any
    // snapshot-only job. Surfaced when Job.context's type was corrected
    // (2026-07-29).
    const snapshot = asRecord(asRecord(currentJob.context)?.['snapshot']);
    if (snapshot?.['status'] === 'available') return true;
    return !!currentJob.repo_name;
  }

  openIde(): void {
    const currentJob = this.job();
    if (!currentJob) return;
    const jobId = currentJob.id;
    if (
      jobRunsInVm(currentJob) &&
      currentJob.workspace_lifecycle &&
      currentJob.workspace_lifecycle.state !== 'unsupported'
    ) {
      this.openVmIde(jobId);
      return;
    }

    this.ideLoading.set(true);
    this.resultMessage.set(null);
    this.resultIsError.set(false);

    this.api.getIdeSession(jobId).subscribe((result) => {
      if (!result) {
        this.ideLoading.set(false);
        return;
      }

      if (result.status === 'active' || result.status === 'idle') {
        this.ideLoading.set(false);
        if (result.code_server_url) {
          window.open(result.code_server_url, '_blank');
        }
        this.noteIdeSource(result);
        return;
      }

      if (result.status === 'available' || result.status === 'expired' || result.status === 'failed') {
        this.startIde(jobId);
        return;
      }

      if (result.status === 'restoring') {
        this.pollIdeSession(jobId);
        return;
      }

      if (result.status === 'unavailable') {
        // The orchestrator says why when it knows (a contained browser
        // transport, an unreachable VM); the generic line is the last resort.
        this.resultMessage.set(result.error || this.transloco.translate('jobReview.messages.ideUnavailable'));
        this.resultIsError.set(true);
      }
      this.ideLoading.set(false);
    });
  }

  private startIde(jobId: string, again = false): void {
    this.api.startIdeSession(jobId).subscribe((startResult) => {
      if (!startResult) {
        this.resultMessage.set(this.transloco.translate('jobReview.messages.ideFailed'));
        this.resultIsError.set(true);
        this.ideLoading.set(false);
        return;
      }
      if (startResult.status === 'unavailable' || startResult.status === 'failed') {
        this.resultMessage.set(
          startResult.error || this.transloco.translate('jobReview.messages.ideFailed'),
        );
        this.resultIsError.set(true);
        this.ideLoading.set(false);
        return;
      }
      this.pollIdeSession(jobId, again);
    });
  }

  /** What the person has to know of the files in the IDE (`ideSourceNote`), as
   *  a note and not an error. */
  private noteIdeSource(result: IdeSessionStatus): void {
    const note = ideSourceNote(result, this.transloco);
    if (note) {
      this.resultMessage.set(note);
      this.resultIsError.set(false);
    }
  }

  /** The tab is opened in the click and waits there until the VM is awake. */
  private openVmIde(jobId: string): void {
    const tab = reserveVmIdeTab(this.transloco.translate('jobs.lifecycle.wakingTab'));
    if (!tab) {
      this.resultMessage.set(this.transloco.translate('jobs.lifecycle.popupBlocked'));
      this.resultIsError.set(true);
      return;
    }
    this.vmIdeTab?.abandon();
    this.vmIdeTab = new VmIdeTab(jobId, tab, {
      open: () => this.api.startIdeSession(jobId),
      start: leaseId => this.api.startIdeSession(jobId, leaseId),
      status: leaseId => this.api.getIdeSession(jobId, leaseId),
      close: leaseId => this.api.closeVmIdeLease(jobId, leaseId),
    }, messageKey => {
      this.vmIdeTab = null;
      this.ideLoading.set(false);
      if (messageKey) {
        this.resultMessage.set(this.transloco.translate(messageKey));
        this.resultIsError.set(true);
      }
    });
    this.ideLoading.set(true);
    this.vmIdeTab.start();
  }

  private pollIdeSession(jobId: string, startedAgain = false): void {
    if (this.idePollingInterval) clearInterval(this.idePollingInterval);
    this.idePollAttempts = 0;

    const interval = setInterval(() => {
      this.idePollAttempts += 1;
      if (this.idePollAttempts > this.maxIdePollAttempts) {
        if (this.idePollingInterval) clearInterval(this.idePollingInterval);
        this.idePollingInterval = null;
        this.ideLoading.set(false);
        this.resultMessage.set(this.transloco.translate('jobReview.messages.ideSlow'));
        this.resultIsError.set(true);
        return;
      }

      this.api.getIdeSession(jobId).subscribe((result) => {
        // An answer that outlived its poll must not start or open anything.
        if (!result || this.idePollingInterval !== interval) return;

        if (result.status === 'active' || result.status === 'idle') {
          if (this.idePollingInterval) clearInterval(this.idePollingInterval);
          this.idePollingInterval = null;
          this.ideLoading.set(false);
          if (result.code_server_url) {
            window.open(result.code_server_url, '_blank');
          }
          this.noteIdeSource(result);
        } else if (result.status === 'failed' || result.status === 'unavailable') {
          if (this.idePollingInterval) clearInterval(this.idePollingInterval);
          this.idePollingInterval = null;
          this.ideLoading.set(false);
          this.resultMessage.set(
            result.error || this.transloco.translate('jobReview.messages.ideFailed'),
          );
          this.resultIsError.set(true);
        } else if (result.status === 'available' && result.snapshot_type === 'workspace') {
          // The job's own workspace fell asleep after the click: nothing is
          // being prepared any more. Start it once more, never in a loop. Any
          // other `available` is an IDE Pod that does not exist yet.
          clearInterval(interval);
          this.idePollingInterval = null;
          if (!startedAgain) {
            this.startIde(jobId, true);
            return;
          }
          this.ideLoading.set(false);
          this.resultMessage.set(this.transloco.translate('jobs.lifecycle.wakeTimedOut'));
          this.resultIsError.set(true);
        }
      });
    }, 3000);
    this.idePollingInterval = interval;
  }

  /**
   * The first click asks, the second approves, and there is no way back. The
   * second half of a double click, or a held Enter key, is no answer: each
   * click counts from the one before.
   */
  onApprove(): void {
    const now = performance.now();
    const since = now - this.lastApproveClick;
    this.lastApproveClick = now;
    if (!this.confirmingApprove()) this.confirmApprove();
    else if (since > DOUBLE_CLICK_MS) this.approveJob();
  }

  confirmApprove(): void {
    this.confirmingApprove.set(true);
    if (this.confirmTimeout) clearTimeout(this.confirmTimeout);
    // Leaving the button resets it too; touch browsers may never focus it.
    this.confirmTimeout = setTimeout(() => this.confirmingApprove.set(false), 8000);
  }

  approveJob(): void {
    this.confirmingApprove.set(false);
    if (this.confirmTimeout) {
      clearTimeout(this.confirmTimeout);
      this.confirmTimeout = null;
    }

    this.decide(
      (jobId, {announce, refused}) => this.api.approveJob(jobId, undefined, {announce, refused}),
      this.isApproving,
      {done: 'approved', failed: 'approveFailed'},
    );
  }

  /**
   * A job that stopped between two phases, or because it asked for a VM, goes
   * on by an approval: a Resume needs feedback. No second click, because the
   * job is not finished by it.
   */
  approveStop(): void {
    this.decide(
      (jobId, {announce, refused}) => this.api.approveJob(jobId, undefined, {announce, refused}),
      this.isApproving,
      {done: 'continuing', failed: 'continueFailed'},
    );
  }

  upgradeToVm(): void {
    this.decide((jobId, {refused}) => this.api.upgradeJobToVm(jobId, {refused}), this.isUpgrading, {
      done: 'upgradeInitiated',
      failed: 'upgradeFailed',
    });
  }

  continueJob(): void {
    this.decide(
      (jobId, options) => this.api.resumeJob(jobId, undefined, undefined, options),
      this.isResuming,
      {done: 'continuing', failed: 'continueFailed'},
    );
  }

  /** The same task as a new job, whose settings can still be chosen. */
  startOver(): void {
    const job = this.job();
    if (!job?.description) return;
    this.artifacts.reset();
    this.artifacts.description.set(job.description);
    void this.router.navigate(['/jobs/new'], {
      queryParams: job.project_id ? {project: job.project_id} : {},
    });
  }

  continueWithFeedback(): void {
    const feedback = this.feedbackText.trim();
    if (!feedback) return;
    this.decide(
      (jobId, options) =>
        this.api.resumeJob(jobId, feedback, undefined, options).pipe(
          // Sent, whichever job is open by now.
          tap((answer) => answer && this.drafts.delete(jobId)),
        ),
      this.isResuming,
      {done: 'resumedWithFeedback', failed: 'resumeFailed'},
      () => {
        this.feedbackText = '';
        this.feedbackOpen.set(false);
        this.sentFeedback.set(feedback);
      },
    );
  }

  /** The person gave the unsaved files up: the job starts again from Git. */
  resumeWithoutUnsavedFiles(): void {
    const again = this.unsavedResume();
    this.unsavedResume.set(null);
    again?.();
  }

  keepUnsavedFiles(): void {
    this.unsavedResume.set(null);
    // Back to the button that was pressed: the last one here.
    this.focusSoon('.dock-actions > :last-child button', '.dock');
  }

  /**
   * Send a decision about the open job and say what came of it. With
   * `discard`, a Resume gives up the files that are not saved.
   */
  private decide(
    request: (jobId: string, options: JobResumeOptions) => Observable<unknown>,
    busy: WritableSignal<boolean>,
    messages: {done: string; failed: string},
    afterwards?: () => void,
    discard = false,
  ): void {
    const jobId = this.currentJobId();
    if (!jobId) return;
    busy.set(true);
    this.resultMessage.set(null);
    let reason = '';
    let unsaved = false;
    // Someone may have gone on to another job, and the page is that job's now:
    // a refusal then has a toast, and anything else is not said here.
    const gone = () => this.currentJobId() !== jobId;
    request(jobId, {
      announce: false,
      refused: (why) => {
        if (gone()) this.toast.danger(why);
        else reason = why;
      },
      unsaved: () => {
        if (gone()) this.toast.danger(this.transloco.translate('jobs.unsavedResume.title'));
        else unsaved = true;
      },
      ...(discard ? {discard} : {}),
    }).subscribe((answer) => {
      if (answer) this.decided.emit(jobId);
      if (gone()) return;
      busy.set(false);
      // After a refusal too: the job may stand differently by now.
      if (!answer) this.loadJob();
      if (unsaved) {
        // Not a failure yet: the person is asked first.
        this.unsavedResume.set(() => this.decide(request, busy, messages, afterwards, true));
        return;
      }
      this.resultMessage.set(
        this.transloco
          .translate(`jobReview.messages.${answer ? messages.done : messages.failed}`, {reason})
          .trim(),
      );
      this.resultIsError.set(!answer);
      if (!answer) {
        // The button was out of use while it waited, and lost the focus.
        this.focusSoon('.message', '.dock');
        return;
      }
      afterwards?.();
      this.loadJob();
      // The verdict at the top now says how the job stands.
      this.scroller()?.nativeElement.scrollTo?.({top: 0, behavior: scrollBehavior()});
      this.focusSoon('.message', '.dock');
    });
  }

  /**
   * Copy the job's declared deliverables into its shared cloud folder. The
   * endpoint is re-syncable, so this doubles as "re-sync" after a
   * resume-with-feedback. Does not open the folder — that's
   * {@link openExportedFolder}, a separate click, because the copy regularly
   * outlives the ~5s of transient user activation a popup needs.
   * exportJobToSharedFolder toasts success/error.
   */
  exportToCloud(): void {
    const jobId = this.currentJobId();
    if (!jobId) return;

    this.isExportingToCloud.set(true);
    this.resultMessage.set(null);

    this.api.exportJobToSharedFolder(jobId).subscribe((result) => {
      if (this.currentJobId() !== jobId) return;
      this.isExportingToCloud.set(false);
      if (result) {
        this.resultIsError.set(false);
        // Refresh so exported_at ("last synced at") and exported_folder_url
        // land — the latter is what reveals the "Open cloud folder" button.
        this.loadJob();
      } else {
        this.resultMessage.set(
          this.transloco.translate('jobReview.messages.exportFailed'),
        );
        this.resultIsError.set(true);
      }
    });
  }

  /** Open the already-exported folder. Synchronous inside the click handler so
   *  the browser keeps user activation and allows the new tab. */
  openExportedFolder(): void {
    const url = this.job()?.exported_folder_url;
    if (url) {
      window.open(url, '_blank', 'noopener');
    }
  }

  /** Delegates to the shared helper — this was copy-pasted in two
   *  components before the job tool card became the third consumer. */
  jobStatusTone(status: string): BadgeTone {
    return sharedJobStatusTone(status);
  }

  protected readonly lifecycleReasonKey = workspaceLifecycleReasonKey;
  protected readonly unsavedFilesAreKept = unsavedFilesAreKept;
  protected readonly effectiveJobStatus = effectiveJobStatus;

  formatDate(dateString: string, withYear = false): string {
    const date = new Date(dateString);
    return date.toLocaleDateString(this.transloco.getActiveLang(), {
      ...(withYear ? {year: 'numeric'} : {}),
      day: '2-digit',
      month: 'short',
      hour: '2-digit',
      minute: '2-digit',
      hour12: false,
    });
  }
}
