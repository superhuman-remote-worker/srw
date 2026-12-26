import {SidebarToggleComponent} from '../../shell/sidebar-toggle/sidebar-toggle.component';
import {ProjectNamePipe, injectProjectName} from '../../core/pipes/project-name.pipe';
import {
  Component,
  DestroyRef,
  ElementRef,
  computed,
  inject,
  OnDestroy,
  OnInit,
  signal,
  viewChild,
} from '@angular/core';
import {takeUntilDestroyed} from '@angular/core/rxjs-interop';
import {catchError, finalize, forkJoin, of} from 'rxjs';
import {DatePipe} from '@angular/common';
import {ActivatedRoute, ParamMap, Router} from '@angular/router';
import {ApiService, IdeSessionStatus} from '../../core/services/api.service';
import {ideSourceNote} from '../../core/util/ide-note';
import {LiveSessionService} from '../../core/services/live-session.service';
import {RunRecordDownloadService} from '../../core/services/run-record-download.service';
import {DataService} from '../../core/services/data.service';
import {UserService} from '../../core/services/user.service';
import {environment} from '../../core/environment';
import {JobSummary} from '../../core/models/audit.model';
import {
  workspaceContractSummary as formatWorkspaceContractSummary,
  workspaceContractTitle as formatWorkspaceContractTitle,
  workspaceContractWarns as warnsForWorkspaceContract,
} from '../../core/util/workspace-contract-presentation';
import {VMCreationWaitComponent} from '../../core/components/vm-creation-wait.component';
import {
  JobDetailPanelComponent,
  type JobDetailState,
  pausedReason,
  waitingReason,
} from './job-detail-panel.component';
import {TranslocoPipe, TranslocoService} from '@jsverse/transloco';
import {AppButtonComponent} from '../../ui/button';
import {AppBadgeComponent, type BadgeTone} from '../../ui/badge';
import {AppInputComponent} from '../../ui/input';
import {AppSpinnerComponent} from '../../ui/spinner';
import {AppIconComponent} from '../../ui/icon';
import {AppIconButtonComponent} from '../../ui/icon-button';
import {AppConfirmNameDialogComponent} from '../../ui/confirm-name-dialog';
import {AppDialogComponent} from '../../ui/dialog';
import {AppToastService} from '../../ui/toast';
import {AppMenuComponent, AppMenuItemComponent, AppMenuTriggerDirective} from '../../ui/menu';
import {ViewportService} from '../../core/services/viewport.service';
import {
  canResumeFromJobsList,
  effectiveJobStatus,
  heldCopy,
  isTerminalJobStatus,
  jobBadgeKey,
  jobStatusTone as sharedJobStatusTone,
} from '../../core/util/job-status';
import {JobListParams} from '../../core/models/audit.model';
import {VmIdeTab, reserveVmIdeTab} from '../../core/util/vm-ide-tab';
import {jobRunsInVm, workspaceLifecycleReasonKey} from '../../core/util/vm-lifecycle';
import {workspaceCreationMessageKey, workspaceCreationMessageParams} from '../../core/util/workspace-creation';
import {MultiSelectOption} from '../../ui/multi-select';
import {UpcomingJobsComponent} from './upcoming-jobs.component';
import {JobFilterBarComponent} from './job-filter-bar.component';
import {JobFilterPanelComponent} from './job-filter-panel.component';
import {JobListFooterComponent} from './job-list-footer.component';
import {JobPageSizePreference} from './job-list-preferences';
import {
  DEFAULT_JOB_FILTERS,
  DEFAULT_PAGE_SIZE,
  JobFilterToken,
  JobListFilters,
  PAGE_SIZE_OPTIONS,
  activeFilterTokens,
  clearJobFilters,
  jobFiltersToApiQuery,
  jobFiltersToQueryParams,
  parseJobFilters,
  removeFilterToken,
  setPageSize,
} from './job-filters';
import {JobCloudAction, jobCloudAction} from '../../core/util/job-cloud';
import {newRequestId} from '../../core/util/request-id';
import {jobWorkspaceUrl} from '../../core/util/job-workspace-url';
import {JOB_TITLE_MAX_LENGTH, jobDisplayName, jobMayStillBeNamed, jobNameSuggestion} from '../../core/util/job-name';
import {worksWithoutPhases} from '../../core/util/phases';
import {AppInlineEditableTextComponent} from '../../ui/inline-editable-text';
import {mayChangeJob, projectRoles} from '../../core/util/job-control';
import {uuidParam} from '../../core/util/uuid-param';
import {ProjectMemberRole} from '../../core/models/api.model';

/**
 * Angular's ParamMap keeps repeated keys, which is how multi-value filters
 * travel (`?status=failed&status=paused`). Flatten to the shape the codec
 * takes: a single string when there is one, an array when there are several.
 */
function readParamMap(params: ParamMap): Record<string, string | string[]> {
  const out: Record<string, string | string[]> = {};
  for (const key of params.keys) {
    const all = params.getAll(key);
    out[key] = all.length > 1 ? all : all[0];
  }
  return out;
}

/** A row in the hierarchical job list. */
interface JobRow {
  job: JobSummary;
  depth: number;        // 0 = root, 1 = child
  hasChildren: boolean;
  isChild: boolean;
  /**
   * `'detail'` is the expanded panel for `job`, rendered as its own row so the
   * table keeps one cell grid. It shares the job's id, so the @for must track
   * on kind + id or the two collide.
   */
  kind: 'job' | 'detail';
}

// The outbox affordance (re-sync a job's deliverables into its owner's cloud
// folder) lives in core/util/job-cloud, shared with the job review page;
// re-exported here for this component's callers and specs.
export {jobCloudAction};
export type {JobCloudAction};

/**
 * Job List component that displays jobs with filtering and actions.
 */
@Component({
  selector: 'app-job-list',
  standalone: true,
  imports: [
    ProjectNamePipe,
    SidebarToggleComponent, TranslocoPipe, DatePipe,
    AppButtonComponent,
    AppBadgeComponent,
    AppInputComponent,
    AppSpinnerComponent,
    AppIconComponent,
    AppIconButtonComponent,
    AppConfirmNameDialogComponent,
    AppDialogComponent,
    AppMenuComponent,
    AppMenuItemComponent,
    AppMenuTriggerDirective,
    JobFilterBarComponent,
    JobFilterPanelComponent,
    JobListFooterComponent,
    JobDetailPanelComponent,
    VMCreationWaitComponent,
    AppInlineEditableTextComponent,
    UpcomingJobsComponent,
  ],
  template: `
    <div class="job-list-container">
      <!-- Header with filters -->
      <div class="header-bar">
        <app-sidebar-toggle />
        <span class="title">{{ 'jobs.title' | transloco }}</span>
        <div class="header-actions">
          @if (snapshotStats()?.available) {
            <span class="snapshot-stats" [title]="'jobs.tooltip.snapshotStats' | transloco">
              {{ 'jobs.snapshotsSummary' | transloco:{ count: snapshotStats()!.total_snapshots, size: formatBytes(snapshotStats()!.total_size_bytes) } }}
            </span>
          }
          @if (pendingReviewCount() > 0) {
            <app-button
              variant="warning"
              size="sm"
              [ariaLabel]="'jobs.tooltip.reviewQueue' | transloco"
              (clicked)="goToReview()"
            >
              {{ 'jobs.reviewQueue' | transloco:{ count: pendingReviewCount() } }}
            </app-button>
          }
          <!-- Refresh is desktop-only: on mobile the list auto-refreshes every
               30s (and the browser's pull-to-refresh works), so the button is
               dropped to keep the header to the two actions that matter. -->
          @if (!viewport.isMobile()) {
            <app-button
              variant="ghost"
              size="sm"
              [ariaLabel]="
                (livePaused() ? 'jobs.live.resume' : 'jobs.live.pause') | transloco
              "
              (clicked)="toggleLive()"
            >
              {{ (livePaused() ? 'jobs.live.paused' : 'jobs.live.on') | transloco }}
            </app-button>
            <app-button
              variant="secondary"
              size="sm"
              [disabled]="isLoading()"
              (clicked)="refresh()"
            >
              {{ 'jobs.refresh' | transloco }}
            </app-button>
          }
          <app-button
            variant="primary"
            size="sm"
            (clicked)="goToCreate()"
          >
            <app-icon size="sm">add</app-icon> {{ 'jobs.newJob' | transloco }}
          </app-button>
        </div>
      </div>

      <app-upcoming-jobs [roles]="projectRoles()" (started)="refresh()" />

      <div class="filter-row">
        <app-job-filter-bar
          [filters]="filters()"
          [tokens]="tokens()"
          [statusCounts]="statusCounts()"
          [totalCount]="facetTotal()"
          [search]="searchDraft()"
          [panelOpen]="panelOpen()"
          (statusToggle)="toggleStatus($event)"
          (clearStatuses)="patchFilters({status: []})"
          (searchInput)="onSearchInput($event)"
          (togglePanel)="panelOpen.set(!panelOpen())"
          (removeToken)="onRemoveToken($event)"
          (clearAll)="onClearAll()"
        />
        <app-job-filter-panel
          [open]="panelOpen()"
          [filters]="filters()"
          [projects]="projectOptions()"
          (closed)="panelOpen.set(false)"
          (patch)="patchFilters($event)"
        />
      </div>

      @if (filters().page > 1) {
        <p class="live-note">
          {{ 'jobs.live.pausedOnPage' | transloco:{ page: filters().page } }}
          <button type="button" class="live-note__jump" (click)="goToPage(1)">
            {{ 'jobs.live.backToLive' | transloco }}
          </button>
        </p>
      }

      @if (pendingNewCount() > 0) {
        <button type="button" class="new-jobs-pill" (click)="showNewJobs()">
          {{ 'jobs.live.newJobs' | transloco:{ count: pendingNewCount() } }}
        </button>
      }

      <p class="sr-only" role="status">
        {{ 'jobs.filter.resultAnnouncement' | transloco:{ count: rootCount() } }}
      </p>

      <!-- Loading State -->
      @if (isLoading() && jobs().length === 0) {
        <div class="loading-state">
          <app-spinner size="lg" tone="accent" />
          <span>{{ 'jobs.loading' | transloco }}</span>
        </div>
      }

      <!-- Empty State -->
      @if (!isLoading() && displayRows().length === 0) {
        <div class="empty-state">
          <span class="empty-icon">&#x1F4CB;</span>
          <span>{{ 'jobs.noJobsFound' | transloco }}</span>
          @if (tokens().length > 0) {
            <span class="empty-hint">{{ 'jobs.noJobsHintFilter' | transloco }}</span>
          } @else {
            <span class="empty-hint">{{ 'jobs.noJobsHintEmpty' | transloco }}</span>
          }
        </div>
      }

      <!-- Job Table -->
      <div #tableTop tabindex="-1" class="table-anchor"></div>
      @if (displayRows().length > 0) {
        <div class="table-container">
          <table class="job-table app-table">
            <thead>
              <tr>
                <th class="col-prompt">{{ 'jobs.colJob' | transloco }}</th>
                <th class="col-project">{{ 'jobs.colProject' | transloco }}</th>
                <th class="col-status">{{ 'jobs.colStatus' | transloco }}</th>
                <th class="col-created">{{ 'jobs.colCreated' | transloco }}</th>
                <th class="col-actions">{{ 'jobs.colActions' | transloco }}</th>
              </tr>
            </thead>
            <tbody>
              @for (row of displayRows(); track row.kind + ':' + row.job.id) {
                @if (row.kind === 'detail') {
                  <tr class="detail-row">
                    <td [attr.colspan]="shownColumns()">
                      <app-job-detail-panel
                        [job]="row.job"
                        [data]="jobDetails()[row.job.id] ?? null"
                        [childCount]="getChildCount(row.job.id)"
                        (subtreeRequested)="loadSubtreeUsage(row.job.id)"
                        (subjobSelected)="openSubjob($event)"
                        (revealRows)="revealSubjobRows()"
                      />
                    </td>
                  </tr>
                } @else {
                <tr
                  [class.selected]="selectedJobId() === row.job.id"
                  [class.child-row]="row.isChild"
                  (click)="onRowClick(row.job.id, $event)"
                >
                  <td class="prompt-cell">
                    <div class="prompt-inner" [style.padding-left.px]="row.isChild ? 16 : 0">
                      <button
                        class="expand-btn"
                        [class.expanded]="isExpanded(row.job.id)"
                        (click)="toggleExpand(row.job.id); $event.stopPropagation()"
                        [title]="(isExpanded(row.job.id) ? 'jobs.tooltip.collapseDetails' : 'jobs.tooltip.expandDetails') | transloco"
                        [attr.aria-expanded]="isExpanded(row.job.id)"
                        [attr.aria-label]="(isExpanded(row.job.id) ? 'jobs.tooltip.collapseDetails' : 'jobs.tooltip.expandDetails') | transloco"
                      >
                        <span class="expand-chevron">&#9206;</span>
                      </button>
                      @if (!row.isChild && (row.job.subjob_count ?? 0) > 0) {
                        <span
                          class="subjob-count"
                          [class.live]="row.job.status === 'waiting'"
                          [title]="'jobs.tooltip.subjobCount' | transloco: {count: row.job.subjob_count}"
                        >{{ row.job.subjob_count }}</span>
                      }
                      @if (row.isChild) {
                        <span class="child-connector">\u2514</span>
                      }
                      @if (getUserColor(row.job.user_id)) {
                        <span
                          class="user-dot"
                          [style.background]="getUserColor(row.job.user_id)"
                          [title]="getUserName(row.job.user_id)"
                        ></span>
                      }
                      <!-- The job's name: its title once someone named it, else
                           the task text. The pencil renames; the task text is
                           untouched and stays in the panel below. -->
                      <span class="prompt-text" data-testid="job-name">
                        @if (canChange(row.job)) {
                          <app-inline-editable-text
                            class="two-lines"
                            [value]="jobName(row.job)"
                            [editValue]="jobNameSuggestion(row.job)"
                            [maxLength]="jobTitleMaxLength"
                            [ariaLabel]="'common.rename' | transloco"
                            (save)="onRenameJob(row.job, $event)"
                          />
                        } @else {
                          <!-- A project viewer reads: no pencil. -->
                          {{ jobName(row.job) }}
                        }
                      </span>
                    </div>
                    <div class="job-id" [style.padding-left.px]="row.isChild ? 16 : 0">
                      {{ row.job.id }}
                      @if (row.isChild && row.job.config_name) {
                        <span class="config-badge">{{ row.job.config_name }}</span>
                      }
                    </div>
                    @if (row.job.workspace_contract) {
                      <div
                        class="workspace-contract"
                        [class.warning]="workspaceContractWarns(row.job)"
                        [style.padding-left.px]="row.isChild ? 16 : 0"
                        [title]="workspaceContractTitle(row.job)"
                      >
                        {{ workspaceContractSummary(row.job) }}
                      </div>
                    }
                    @if (row.job.workspace_lifecycle; as lifecycle) {
                      <div class="workspace-recovery" [style.padding-left.px]="row.isChild ? 16 : 0" role="status">
                        {{ ('jobs.lifecycle.state.' + lifecycle.state) | transloco }}
                        @if (lifecycle.idle_expires_at) {
                          · {{ lifecycle.idle_expires_at | date:'shortTime' }}
                        }
                        @if (lifecycle.reason_code) {
                          · {{ lifecycleReasonKey(lifecycle.reason_code) | transloco }}
                        }
                      </div>
                    }
                    @if (row.job.workspace_recovery) {
                      <div
                        class="workspace-recovery"
                        [class.attention]="row.job.workspace_recovery.state === 'paused_attention'"
                        [style.padding-left.px]="row.isChild ? 16 : 0"
                      >
                        {{ row.job.workspace_recovery.message }}
                      </div>
                    } @else if (row.job.vm_creation; as creation) {
                      <div
                        class="workspace-recovery vm-creation"
                        [class.attention]="creation.state === 'attention'"
                        [style.padding-left.px]="row.isChild ? 16 : 0"
                      >
                        @if (creation.wait) {
                          <app-vm-creation-wait [creation]="creation" />
                        } @else {
                          {{ row.job.error_message || creation.message }}
                        }
                      </div>
                    }
                    @if (row.job.workspace_creation; as creation) {
                      <div class="workspace-recovery" [class.attention]="creation.state === 'attention'"
                           [style.padding-left.px]="row.isChild ? 16 : 0" role="status">
                        {{ workspaceCreationMessageKey(creation) | transloco: workspaceCreationMessageParams(creation) }}
                      </div>
                    }
                    @if (row.job.status === 'failed' && row.job.error_message && !row.job.vm_creation && !row.job.workspace_creation) {
                      <div class="job-error" [style.padding-left.px]="row.isChild ? 16 : 0" [title]="row.job.error_message">
                        {{ 'jobs.failureReason' | transloco }}: {{ row.job.error_message }}
                      </div>
                    }
                    @if (heldCopy(row.job); as held) {
                      <div class="job-error" [style.padding-left.px]="row.isChild ? 16 : 0">
                        {{ 'jobs.detail.pausedReason' | transloco }}: {{ held.key | transloco }}
                      </div>
                    } @else if (!row.job.workspace_creation && pausedReason(row.job); as paused) {
                      <div class="job-error" [style.padding-left.px]="row.isChild ? 16 : 0" [title]="paused">
                        {{ 'jobs.detail.pausedReason' | transloco }}: {{ paused }}
                      </div>
                    }
                    @if (!row.job.workspace_creation && waitingReason(row.job); as waiting) {
                      <div class="workspace-recovery attention" [style.padding-left.px]="row.isChild ? 16 : 0">
                        {{ 'jobs.detail.waitingReason' | transloco }}: {{ waiting }}
                      </div>
                    }
                  </td>
                  <td class="project-cell">
                    <span
                      class="project-name"
                      [class.empty]="!row.job.project_id"
                      [title]="row.job.project_id ? (((row.job.project_name | projectName: row.job.project_id) || ('jobs.projectUnknown' | transloco)) + ' · ' + row.job.project_id) : ('jobs.projectNone' | transloco)"
                    >
                      {{ (row.job.project_name | projectName: row.job.project_id) || (row.job.project_id ? ('jobs.projectUnknown' | transloco) : ('jobs.projectNone' | transloco)) }}
                    </span>
                  </td>
                  <td>
                    <div class="status-cell-inner">
                      @if (row.job.pending_approval) {
                        <app-badge tone="warning" size="sm">
                          {{ 'jobs.status.waiting_approval' | transloco }}
                        </app-badge>
                      } @else {
                        <app-badge [tone]="jobStatusTone(effectiveJobStatus(row.job))" size="sm">
                          {{ (jobBadgeKey(row.job) ?? 'jobs.status.' + effectiveJobStatus(row.job)) | transloco }}
                        </app-badge>
                      }
                      @if (row.job.status === 'waiting' && row.hasChildren) {
                        <span class="delegation-badge" [title]="'jobs.tooltip.delegationWaiting' | transloco">
                          {{ 'jobs.delegationChildren' | transloco:{ count: getChildCount(row.job.id) } }}
                        </span>
                      }
                      @if (row.isChild && row.job.creation_order != null) {
                        <span class="delegation-badge" [title]="'jobs.tooltip.delegationChild' | transloco:{ order: row.job.creation_order }">
                          #{{ row.job.creation_order }}
                        </span>
                      }
                      @if (row.job.snapshot_status === 'available') {
                        <span class="snapshot-badge" [title]="'jobs.tooltip.snapshotAvailable' | transloco">S</span>
                      }
                    </div>
                  </td>
                  <td class="created-cell">
                    {{ formatDate(row.job.created_at) }}
                  </td>
                  <td class="actions-cell">
                    <!-- One primary per row: View (ghost), at most one contextual
                         action the status demands, and the overflow menu that holds
                         everything else. On mobile only the menu renders. -->
                    @if (!viewport.isMobile()) {
                      <app-button
                        variant="ghost"
                        size="sm"
                        [ariaLabel]="'jobs.tooltip.view' | transloco"
                        (clicked)="viewJob(row.job.id); $event.stopPropagation()"
                      >
                        {{ 'jobs.action.view' | transloco }}
                      </app-button>
                      @if (row.job.pending_approval) {
                        <!-- The job is blocked on a sudo/VM-upgrade decision:
                             Resume would do nothing — route to the request. -->
                        <app-button
                          variant="warning"
                          size="sm"
                          [ariaLabel]="'jobs.tooltip.approveRequest' | transloco"
                          (clicked)="goToApproveRequest(row.job); $event.stopPropagation()"
                        >
                          {{ 'jobs.action.approveRequest' | transloco }}
                        </app-button>
                      } @else if (row.job.status === 'pending_review') {
                        <app-button
                          variant="warning"
                          size="sm"
                          [ariaLabel]="'jobs.tooltip.reviewJob' | transloco"
                          (clicked)="reviewJob(row.job.id); $event.stopPropagation()"
                        >
                          {{ 'jobs.action.review' | transloco }}
                        </app-button>
                      } @else if (row.job.status === 'completed') {
                        <app-button
                          variant="ghost"
                          size="sm"
                          (clicked)="reviewJob(row.job.id); $event.stopPropagation()"
                        >
                          {{ 'jobs.action.viewResult' | transloco }}
                        </app-button>
                      } @else if (row.job.workspace_recovery?.retryable && canChange(row.job)) {
                        <app-button
                          variant="success"
                          size="sm"
                          [ariaLabel]="'jobs.tooltip.retryRecovery' | transloco"
                          (clicked)="retryWorkspaceRecovery(row.job); $event.stopPropagation()"
                        >
                          {{ 'jobs.action.retryRecovery' | transloco }}
                        </app-button>
                      } @else if (canChange(row.job) && canResumeFromJobsList(row.job)) {
                        <app-button
                          variant="success"
                          size="sm"
                          [ariaLabel]="'jobs.tooltip.resumeJob' | transloco"
                          (clicked)="resumeJob(row.job.id); $event.stopPropagation()"
                        >
                          {{ 'jobs.action.resume' | transloco }}
                        </app-button>
                      }
                    }
                    <app-icon-button
                      size="sm"
                      [ariaLabel]="'jobs.tooltip.moreActions' | transloco"
                      [appMenuTrigger]="rowMenu"
                      menuPlacement="bottom-end"
                      (click)="$event.stopPropagation()"
                    >
                      <app-icon size="sm">more_vert</app-icon>
                    </app-icon-button>
                    <app-menu #rowMenu>
                      <app-menu-item (activated)="viewJob(row.job.id)">{{ 'jobs.action.view' | transloco }}</app-menu-item>
                      @if (row.job.pending_approval) {
                        <app-menu-item (activated)="goToApproveRequest(row.job)">{{ 'jobs.action.approveRequest' | transloco }}</app-menu-item>
                      } @else if (row.job.status === 'pending_review') {
                        <app-menu-item (activated)="reviewJob(row.job.id)">{{ 'jobs.action.review' | transloco }}</app-menu-item>
                      } @else if (row.job.status === 'completed') {
                        <app-menu-item (activated)="reviewJob(row.job.id)">{{ 'jobs.action.viewResult' | transloco }}</app-menu-item>
                      } @else if (row.job.workspace_recovery?.retryable && canChange(row.job)) {
                        <app-menu-item (activated)="retryWorkspaceRecovery(row.job)">{{ 'jobs.action.retryRecovery' | transloco }}</app-menu-item>
                      } @else if (row.job.status === 'processing' && canChange(row.job)) {
                        <app-menu-item (activated)="pauseJob(row.job.id)">{{ 'jobs.action.pause' | transloco }}</app-menu-item>
                      } @else if (canChange(row.job) && canResumeFromJobsList(row.job)) {
                        <app-menu-item (activated)="resumeJob(row.job.id)">{{ 'jobs.action.resume' | transloco }}</app-menu-item>
                      }
                      @if (!row.job.pending_approval && isStoppedJob(row.job)) {
                        <!-- Why it stopped, what it handed in, and the ways on. -->
                        <app-menu-item (activated)="reviewJob(row.job.id)">{{ 'jobs.action.viewResult' | transloco }}</app-menu-item>
                      }
                      @if (getWorkspaceUrl(row.job)) {
                        <app-menu-item (activated)="openWorkspace(row.job)">{{ 'jobs.action.workspace' | transloco }}</app-menu-item>
                      }
                      @if (canOpenIde(row.job) && canChange(row.job)) {
                        <app-menu-item (activated)="openIde(row.job.id)">
                          @if (ideLoadingJobIds().has(row.job.id)) {
                            {{ 'jobs.action.starting' | transloco }}
                          } @else {
                            {{ 'jobs.action.ide' | transloco }}
                          }
                        </app-menu-item>
                      }
                      @if (row.job.status !== 'completed' && row.job.status !== 'cancelled' && canChange(row.job)) {
                        <app-menu-item (activated)="askCancel(row.job)">{{ 'jobs.action.cancel' | transloco }}</app-menu-item>
                      }
                      @if (row.job.status === 'completed' && !row.job.project_id) {
                        <app-menu-item (activated)="togglePromote(row.job.id)">{{ 'jobs.action.promote' | transloco }}</app-menu-item>
                      }
                      <!-- Exporting or re-syncing writes into the owner's cloud folder:
                           not for a viewer, who may still open an exported folder. -->
                      @switch (cloudAction(row.job)) {
                        @case ('export') {
                          @if (canChange(row.job)) {
                            <app-menu-item (activated)="exportJobToSharedFolder(row.job.id)">{{ 'jobs.action.exportToCloud' | transloco }}</app-menu-item>
                          }
                        }
                        @case ('open') {
                          <app-menu-item (activated)="openExportedFolder(row.job)">{{ 'jobs.action.openCloudFolder' | transloco }}</app-menu-item>
                          @if (canChange(row.job)) {
                            <app-menu-item (activated)="exportJobToSharedFolder(row.job.id)">{{ 'jobs.action.resyncCloudFolder' | transloco }}</app-menu-item>
                          }
                        }
                        @case ('exported') {
                          @if (canChange(row.job)) {
                            <app-menu-item (activated)="exportJobToSharedFolder(row.job.id)">{{ 'jobs.action.resyncCloudFolder' | transloco }}</app-menu-item>
                          }
                        }
                      }
                      <!-- What the job ran with, as one JSON file. Reading only:
                           a viewer gets it too. -->
                      <app-menu-item
                        [disabled]="runRecords.isDownloading('job', row.job.id)"
                        (activated)="downloadRunRecord(row.job.id)"
                      >{{ 'jobs.action.downloadRunRecord' | transloco }}</app-menu-item>
                      @if (row.job.status !== 'processing' && row.job.status !== 'paused' && row.job.status !== 'reviewing' && row.job.status !== 'waiting') {
                        <app-menu-item tone="danger" (activated)="askDelete(row.job)">{{ 'jobs.action.delete' | transloco }}</app-menu-item>
                      }
                    </app-menu>
                  </td>
                </tr>
                @if (promoteJobId() === row.job.id) {
                  <tr class="promote-row" (click)="$event.stopPropagation()">
                    <td [attr.colspan]="shownColumns()">
                      <div class="promote-form">
                        <app-input
                          size="sm"
                          [placeholder]="'jobs.promote.namePlaceholder' | transloco"
                          [value]="promoteName()"
                          (valueChange)="promoteName.set($event)"
                        />
                        <app-input
                          size="sm"
                          [placeholder]="'jobs.promote.descriptionPlaceholder' | transloco"
                          [value]="promoteDescription()"
                          (valueChange)="promoteDescription.set($event)"
                        />
                        <app-input
                          size="sm"
                          [placeholder]="'jobs.promote.goalPlaceholder' | transloco"
                          [value]="promoteGoal()"
                          (valueChange)="promoteGoal.set($event)"
                        />
                        <app-button
                          variant="info"
                          size="sm"
                          [disabled]="!promoteName().trim()"
                          (clicked)="submitPromote(row.job.id)"
                        >
                          {{ 'jobs.action.createProject' | transloco }}
                        </app-button>
                        <app-button
                          variant="secondary"
                          size="sm"
                          (clicked)="promoteJobId.set(null)"
                        >
                          {{ 'jobs.action.cancel' | transloco }}
                        </app-button>
                      </div>
                    </td>
                  </tr>
                }
                }
              }
            </tbody>
          </table>
        </div>
      }

      <!-- Footer -->
      <app-job-list-footer
        [page]="filters().page"
        [pageSize]="filters().pageSize"
        [count]="rootCount()"
        [total]="total()"
        [totalIsCapped]="totalIsCapped()"
        [hasMore]="hasMore()"
        [loading]="isLoading()"
        [pageSizeOptions]="pageSizeOptions"
        (pageChange)="goToPage($event)"
        (pageSizeChange)="onPageSizeChange($event)"
      />

      <!-- Confirm delete — themed dialog (replaces the old inline two-tap; mirrors Sessions). -->
      <app-dialog
        [open]="confirmDeleteOpen()"
        [title]="'jobs.confirmDelete' | transloco"
        size="sm"
        (closed)="confirmDeleteOpen.set(false)"
      >
        <p>{{ jobName(pendingJob()) }}</p>
        <p class="delete-hint">{{ 'jobs.confirmDeleteHint' | transloco }}</p>
        <div appDialogActions>
          <app-button variant="secondary" (clicked)="confirmDeleteOpen.set(false)">
            {{ 'common.cancel' | transloco }}
          </app-button>
          <app-button variant="danger" (clicked)="onConfirmDelete()">
            {{ 'common.delete' | transloco }}
          </app-button>
        </div>
      </app-dialog>

      <!-- Confirm cancel — themed dialog. -->
      <app-dialog
        [open]="confirmCancelOpen()"
        [title]="'jobs.confirmCancel' | transloco"
        size="sm"
        (closed)="confirmCancelOpen.set(false)"
      >
        {{ 'jobs.confirmCancelHint' | transloco }}
        <div appDialogActions>
          <app-button variant="secondary" (clicked)="confirmCancelOpen.set(false)">
            {{ 'jobs.confirmCancelDismiss' | transloco }}
          </app-button>
          <app-button variant="warning" (clicked)="onConfirmCancel()">
            {{ 'jobs.confirmCancelConfirm' | transloco }}
          </app-button>
        </div>
      </app-dialog>

      <!-- A finished job's files could not be saved: wait, or give them up. -->
      <app-confirm-name-dialog
        [open]="unsavedResumeJobId() !== null"
        [title]="'jobs.unsavedResume.title' | transloco"
        [message]="'jobs.unsavedResume.message' | transloco"
        [cancelLabel]="'jobs.unsavedResume.dismiss' | transloco"
        [confirmLabel]="'jobs.unsavedResume.confirm' | transloco"
        confirmVariant="danger"
        (confirmed)="resumeWithoutUnsavedFiles()"
        (dismissed)="unsavedResumeJobId.set(null)"
      />
    </div>
  `,
  styles: [
    `
      .delete-hint {
        margin: 8px 0 0;
        color: var(--text-secondary);
        font-size: 0.875rem;
      }

      /* Inset from the header's bottom border and from the table head: the
         filters are their own band, not a fringe of either. */
      .filter-row {
        position: relative;
        flex-shrink: 0;
        padding: 0.75rem 1rem;
      }

      .table-anchor {
        outline: none;
      }

      .sr-only {
        position: absolute;
        width: 1px;
        height: 1px;
        margin: -1px;
        padding: 0;
        overflow: hidden;
        clip: rect(0 0 0 0);
        white-space: nowrap;
        border: 0;
      }

      .new-jobs-pill {
        position: sticky;
        top: 0.5rem;
        z-index: 100; /* $z-sticky */
        align-self: center;
        margin: 0 auto 0.5rem;
        padding: 0.25rem 0.9rem;
        border: 1px solid var(--accent-color);
        border-radius: var(--radius-pill);
        background: var(--surface-2, var(--surface-1));
        color: var(--accent-color);
        font-size: 0.875rem;
        cursor: pointer;
      }

      .live-note {
        margin: 0 1rem 0.5rem;
        font-size: 0.75rem;
        color: var(--text-muted, #7f849c);
      }

      .live-note__jump {
        margin-left: 0.5rem;
        border: 0;
        background: none;
        color: var(--accent-color);
        cursor: pointer;
        text-decoration: underline;
      }
      :host {
        display: block;
        height: 100%;
        overflow: hidden;
      }

      .job-list-container {
        display: flex;
        flex-direction: column;
        height: 100%;
        /* Short viewports with stacked banners may not fit the filters and
           footer. Keep those controls reachable by scrolling the list. */
        overflow-y: auto;
        background: var(--panel-bg, var(--panel-bg));
      }

      /* Header */
      .header-bar {
        display: flex;
        align-items: center;
        gap: 12px;
        padding: 10px 12px;
        background: var(--panel-header-bg);
        border-bottom: 1px solid var(--border-color, var(--surface-0));
        flex-shrink: 0;
        flex-wrap: wrap;
      }

      .title {
        font-weight: 600;
        color: var(--text-primary, var(--text-primary));
      }

      .header-actions {
        display: flex;
        align-items: center;
        gap: 8px;
        margin-left: auto;
        flex-wrap: wrap;
      }

      .snapshot-stats {
        font-size: 10px;
        color: var(--text-muted);
        flex-shrink: 0;
      }

      /* Loading State */
      .loading-state {
        display: flex;
        flex-direction: column;
        align-items: center;
        justify-content: center;
        gap: 12px;
        padding: 40px;
        flex: 1;
      }

      /* Empty State */
      .empty-state {
        display: flex;
        flex-direction: column;
        align-items: center;
        justify-content: center;
        gap: 12px;
        padding: 40px;
        color: var(--text-muted);
        flex: 1;
      }

      .empty-icon {
        font-size: 48px;
        opacity: 0.5;
      }

      .empty-hint {
        font-size: 11px;
        opacity: 0.6;
      }

      /* Table */
      .table-container {
        flex: 1;
        min-height: 6rem;
        overflow-y: auto;
        overflow-x: hidden;
      }

      /* Table look comes from the global .app-table (src/styles/_app-table.scss);
         only column widths and row semantics live here. */

      .col-prompt { width: 100%; }
      .col-project { width: 180px; white-space: nowrap; }
      .col-status { white-space: nowrap; }
      .col-created { white-space: nowrap; }
      .col-actions { white-space: nowrap; }

      .job-table tbody tr {
        cursor: pointer;
      }

      /* Hierarchy */
      .status-cell-inner {
        display: flex;
        align-items: center;
        gap: 4px;
      }

      .detail-row > td {
        padding: 0 12px 10px;
        background: var(--surface-0);
      }
      .expand-btn {
        background: color-mix(in srgb, var(--text-muted) 10%, transparent);
        border: 1px solid color-mix(in srgb, var(--text-muted) 25%, transparent);
        border-radius: var(--radius-control);
        color: var(--text-muted);
        cursor: pointer;
        padding: 2px;
        width: 22px;
        height: 22px;
        display: inline-flex;
        align-items: center;
        justify-content: center;
        flex-shrink: 0;
        transition: all 0.15s ease;
      }

      .expand-btn:hover {
        color: var(--text-primary, var(--text-primary));
        background: color-mix(in srgb, var(--text-muted) 20%, transparent);
        border-color: color-mix(in srgb, var(--text-muted) 40%, transparent);
      }

      .expand-chevron {
        display: inline-block;
        font-size: 14px;
        line-height: 1;
        transition: transform 0.15s ease;
        transform: rotate(90deg);
      }

      .expand-btn.expanded .expand-chevron {
        transform: rotate(180deg);
      }

      /* The UNFILTERED size of the tree under this row. It exists because the
         rendered child count cannot carry this signal: the default origin
         filter hides every subjob, so the row would otherwise look childless
         whether or not it has a whole research job running underneath it. */
      .subjob-count {
        display: inline-flex;
        align-items: center;
        justify-content: center;
        min-width: 16px;
        height: 16px;
        padding: 0 4px;
        border-radius: var(--radius-pill);
        background: var(--surface-2);
        color: var(--text-secondary);
        font-size: 10px;
        line-height: 1;
        flex-shrink: 0;
      }
      /* A waiting job is blocked on a child, so on that status the count is
         not a footnote — it is the explanation for the row's own state. */
      .subjob-count.live {
        background: var(--warning-tint);
        color: var(--warning);
      }

      .child-connector {
        color: var(--text-muted);
        font-size: 11px;
        opacity: 0.5;
        flex-shrink: 0;
      }

      .child-row {
        background: rgba(0, 0, 0, 0.15);
      }

      .child-row:hover {
        background: rgba(0, 0, 0, 0.25) !important;
      }

      .config-badge {
        display: inline-block;
        padding: 1px 5px;
        border-radius: var(--radius-tag);
        font-size: 11px;
        font-weight: 500;
        text-transform: uppercase;
        letter-spacing: 0.06em;
        background: color-mix(in srgb, var(--accent-color) 15%, transparent);
        color: var(--accent-color);
        margin-left: 2px;
        flex-shrink: 0;
      }

      .delegation-badge {
        display: inline-block;
        padding: 1px 5px;
        border-radius: var(--radius-tag);
        font-size: 9px;
        font-weight: 500;
        background: var(--info-tint);
        color: var(--info);
        margin-left: 4px;
        flex-shrink: 0;
        cursor: help;
      }

      .snapshot-badge {
        display: inline-block;
        width: 16px;
        height: 16px;
        border-radius: var(--radius-tag);
        font-size: 9px;
        font-weight: 600;
        line-height: 16px;
        text-align: center;
        background: var(--success-tint);
        color: var(--success);
        margin-left: 4px;
        flex-shrink: 0;
        cursor: help;
      }

      /* User dot */
      .user-dot {
        display: inline-block;
        width: 8px;
        height: 8px;
        border-radius: 50%;
        margin-right: 4px;
        vertical-align: middle;
        flex-shrink: 0;
      }

      /* Prompt/Job Cell */
      .prompt-cell {
        max-width: 0;
        overflow: hidden;
      }

      .prompt-inner {
        display: flex;
        align-items: center;
        gap: 4px;
      }

      .prompt-text {
        white-space: nowrap;
        overflow: hidden;
        text-overflow: ellipsis;
      }

      .job-id {
        font-family: 'JetBrains Mono', monospace;
        font-size: 10px;
        color: var(--text-muted);
        white-space: nowrap;
        overflow: hidden;
        text-overflow: ellipsis;
      }

      .job-error {
        margin-top: 3px;
        font-size: 10px;
        color: var(--danger);
        white-space: nowrap;
        overflow: hidden;
        text-overflow: ellipsis;
      }

      .workspace-contract {
        margin-top: 2px;
        color: var(--text-muted);
        font-size: 10px;
        white-space: nowrap;
        overflow: hidden;
        text-overflow: ellipsis;
      }

      .workspace-contract.warning {
        color: var(--warning);
      }

      .workspace-recovery {
        margin-top: 3px;
        color: var(--info);
        font-size: 10px;
      }

      .workspace-recovery.attention {
        color: var(--warning);
      }

      /* Project Cell */
      .project-cell {
        max-width: 180px;
      }

      .project-name {
        display: inline-block;
        max-width: 180px;
        overflow: hidden;
        text-overflow: ellipsis;
        white-space: nowrap;
        vertical-align: middle;
      }

      .project-name.empty {
        color: var(--text-muted);
      }

      /* Created Cell */
      .created-cell {
        font-family: 'JetBrains Mono', monospace;
        font-size: 11px;
        color: var(--text-muted);
      }

      /* Actions */
      .actions-cell {
        white-space: nowrap;
        text-align: right;
      }

      .actions-cell app-button {
        vertical-align: middle;
      }

      .actions-cell app-button + app-button {
        margin-left: 3px;
      }

      /* Footer */
      .footer-bar {
        display: flex;
        align-items: center;
        padding: 8px 12px;
        background: var(--surface-0, var(--surface-0));
        border-top: 1px solid var(--border-color, var(--surface-0));
        flex-shrink: 0;
      }

      .job-count {
        font-size: 11px;
        color: var(--text-muted);
      }

      .promote-row td {
        padding: 0 12px 10px !important;
        border-bottom: 1px solid var(--border-color, var(--surface-0));
      }

      .promote-form {
        display: flex;
        align-items: center;
        gap: 8px;
        flex-wrap: wrap;
        padding: 8px 0;
      }

      .promote-form app-input {
        flex: 1 1 160px;
        min-width: 140px;
      }

      @media (max-width: 768px) {
        .col-created {
          display: none;
        }

        .col-project {
          display: none;
        }

        .created-cell {
          display: none;
        }

        .project-cell {
          display: none;
        }

        .job-id {
          display: none;
        }

        .job-table td {
          padding: 8px 6px;
        }

        .job-table th {
          padding: 8px 6px;
        }

        .job-table {
          table-layout: fixed;
        }

        /* Mobile actions are a single "⋯" kebab (View + everything else live
           inside its menu), so the column only needs room for one icon button.
           That, plus a slightly tighter status column, hands the bulk of the
           width to the job description. */
        .col-prompt {
          width: 62%;
        }

        .col-status {
          width: 24%;
        }

        .col-actions {
          width: 14%;
        }

        /* The column is a lone kebab on mobile; the "ACTIONS" label doesn't
           fit its 14% share and clipped mid-word at the screen edge. (Full
           .job-table prefix: emulated encapsulation stamps [_ngcontent] on
           every selector part, so a bare th.col-actions loses to the base
           .job-table th font-size on specificity.) */
        .job-table th.col-actions {
          font-size: 0;
        }

        /* In the narrower status column, let a secondary badge (delegation
           "N children", snapshot "S", child "#N") wrap under the status pill
           rather than drift right toward the kebab. */
        .status-cell-inner {
          flex-wrap: wrap;
        }

        /* A long status ("Prüfung ausstehend") takes a second line instead of
           covering the kebab. */
        .status-cell-inner app-badge {
          flex-shrink: 1;
          height: auto;
          min-height: 20px;
          padding-block: 3px;
          line-height: 1.2;
          white-space: normal;
          overflow-wrap: anywhere;
        }

        /* Job description: the only identifier on mobile (id + created columns
           are hidden), so let it wrap to two lines instead of a ~15-char
           single-line ellipsis. */
        .prompt-text {
          font-size: 11px;
          flex: 1;
          min-width: 0;
          white-space: normal;
          overflow: hidden;
          display: -webkit-box;
          -webkit-line-clamp: 2;
          -webkit-box-orient: vertical;
        }

        /* Actions: a single kebab pinned to the right edge — the standard
           overflow-menu position, and it pairs with the menu's bottom-end
           placement (panel right edge aligns under the trigger). */
        .actions-cell {
          text-align: right;
        }

        .actions-cell app-icon-button {
          vertical-align: middle;
        }

        .header-bar {
          padding: 8px;
          gap: 6px 8px;
        }

        /* One-line title bar: the title and the action cluster share one row
           (the actions are pushed right by their margin-left:auto). */
        .snapshot-stats {
          /* Low signal on a phone — often just "0 snapshots". Reclaim the space. */
          display: none;
        }

        .table-container {
          overflow-x: hidden;
        }
      }

      /* On a phone the shares above are narrower than the longest one-word
         status ("Fehlgeschlagen") and the 44px kebab. */
      @media (max-width: 480px) {
        .col-prompt { width: auto; }
        .col-status { width: 120px; }
        .col-actions { width: 56px; }
      }
    `,
  ],
})
export class JobListComponent implements OnInit, OnDestroy {
  readonly workspaceCreationMessageKey = workspaceCreationMessageKey;
  readonly workspaceCreationMessageParams = workspaceCreationMessageParams;
  readonly pausedReason = pausedReason;
  readonly heldCopy = heldCopy;
  readonly jobBadgeKey = jobBadgeKey;
  readonly waitingReason = waitingReason;
  private readonly api = inject(ApiService);
  private readonly liveSessionService = inject(LiveSessionService);
  private readonly data = inject(DataService);
  private readonly userService = inject(UserService);
  private readonly transloco = inject(TranslocoService);
  private readonly projectNameOf = injectProjectName();
  private readonly router = inject(Router);
  protected readonly viewport = inject(ViewportService);
  /** Project and Created are hidden on a phone. A row that spans hidden columns
   *  takes width from the ones that show, and the job's name went with it. */
  protected readonly shownColumns = computed(() => (this.viewport.isMobile() ? 3 : 5));
  /** The Jobs list's Resume rule, for the button and the row menu. */
  protected readonly canResumeFromJobsList = canResumeFromJobsList;
  private readonly route = inject(ActivatedRoute);
  private readonly destroyRef = inject(DestroyRef);
  private readonly pageSizePreference = inject(JobPageSizePreference);
  private readonly toast = inject(AppToastService);
  readonly runRecords = inject(RunRecordDownloadService);

  /** Guards against a slow earlier response overwriting a newer one. */
  private requestSerial = 0;
  private searchDebounce: ReturnType<typeof setTimeout> | null = null;
  private readonly tableTop = viewChild<ElementRef<HTMLElement>>('tableTop');

  readonly jobs = signal<JobSummary[]>([]);
  readonly isLoading = signal(false);
  readonly filters = signal<JobListFilters>(clearJobFilters(DEFAULT_JOB_FILTERS));
  /** Draft of the search box, debounced into `filters` (§7.6). */
  readonly searchDraft = signal('');
  readonly panelOpen = signal(false);

  /** Server-authoritative paging state. */
  readonly total = signal<number | null>(null);
  readonly totalIsCapped = signal(false);
  readonly hasMore = signal(false);
  readonly asOf = signal<string | null>(null);

  /** Disjunctive facet counts — never narrowed by the status selection. */
  readonly statusCounts = signal<Record<string, number>>({});
  readonly facetTotal = signal<number | null>(null);

  readonly projectOptions = signal<MultiSelectOption[]>([]);
  /** The caller's role in each loaded project, for `canChange`. */
  protected readonly projectRoles = signal<ReadonlyMap<string, ProjectMemberRole>>(new Map());

  /** Live-refresh state (§7.5). */
  readonly livePaused = signal(false);
  readonly pendingNewCount = signal(0);
  readonly lastUpdatedAt = signal<number | null>(null);

  protected readonly pageSizeOptions = PAGE_SIZE_OPTIONS;
  readonly snapshotStats = signal<{ available: boolean; total_snapshots: number; total_size_bytes: number } | null>(null);
  readonly selectedJobId = signal<string | null>(null);

  // Expand/collapse state for parent jobs
  readonly expandedJobIds = signal<Set<string>>(new Set());
  /**
   * Lazily-loaded panel data, keyed by job id and kept for the life of the view.
   *
   * Cached rather than refetched so collapsing and re-expanding is free, and so
   * expanding five rows costs five loads rather than five per re-open. The list
   * payload cannot supply these: it carries no `config_override` (so no model),
   * no `completed_at` (so no duration) and no usage — verified against the live
   * `/api/jobs` response, which contradicts what the plan assumed.
   */
  readonly jobDetails = signal<Record<string, JobDetailState>>({});

  // In-flight action tracking
  readonly cancelingJobIds = signal<Set<string>>(new Set());
  readonly exportingJobIds = signal<Set<string>>(new Set());
  readonly ideLoadingJobIds = signal<Set<string>>(new Set());
  private idePollingIntervals = new Map<string, ReturnType<typeof setInterval>>();
  /** The tabs that wait for the IDE of a VM, by job. */
  private readonly vmIdeTabs = new Map<string, VmIdeTab>();
  /**
   * One idempotency key per displayed recovery operation. A transport error
   * or 409 cannot tell us whether the write committed, so the key survives
   * until a later list read proves that job moved to a successor or resolved.
   */
  private readonly recoveryRetryRequests = new Map<
    string,
    {jobId: string; requestId: string}
  >();

  // Themed confirm-dialog state (delete + cancel), replacing the old inline
  // two-tap confirms — consistent with the Sessions page.
  readonly confirmDeleteOpen = signal(false);
  /** The job whose Resume was refused because its files are not saved. */
  readonly unsavedResumeJobId = signal<string | null>(null);
  readonly confirmCancelOpen = signal(false);
  readonly pendingJob = signal<JobSummary | null>(null);

  // Promote form state
  readonly promoteJobId = signal<string | null>(null);
  readonly promoteName = signal('');
  readonly promoteDescription = signal('');
  readonly promoteGoal = signal('');

  private refreshInterval: ReturnType<typeof setInterval> | null = null;

  private readonly projectNames = computed(
    () => new Map(this.projectOptions().map((option) => [option.value, option.label])),
  );

  readonly tokens = computed(() => activeFilterTokens(this.filters(), this.projectNames()));

  /**
   * Display roots on this page. The footer counts roots, not rows, because
   * that is the unit the server pages in — a parent's children ride along
   * with it and are never counted against the page size.
   */
  readonly rootCount = computed(
    () => this.jobs().filter((job) => job.is_display_root !== false).length,
  );

  /** Count of jobs awaiting human review — drives the header Review button. */
  readonly pendingReviewCount = computed(
    () =>
      this.statusCounts()['pending_review'] ??
      this.jobs().filter((job) => job.status === 'pending_review').length,
  );

  /**
   * Flatten the server's tree into renderable rows.
   *
   * The hierarchy arrives already resolved: every row carries the
   * `display_root_id` of the tree it belongs to, and `is_display_root` says
   * which one is the head. There is nothing to re-derive — and nothing can be
   * missing, because the server never splits a tree across pages.
   */
  readonly displayRows = computed<JobRow[]>(() => {
    const jobs = this.jobs();
    const expanded = this.expandedJobIds();

    const childrenByRoot = new Map<string, JobSummary[]>();
    const roots: JobSummary[] = [];
    for (const job of jobs) {
      if (job.is_display_root === false && job.display_root_id) {
        const siblings = childrenByRoot.get(job.display_root_id) ?? [];
        siblings.push(job);
        childrenByRoot.set(job.display_root_id, siblings);
      } else {
        roots.push(job);
      }
    }

    const rows: JobRow[] = [];
    for (const root of roots) {
      const children = childrenByRoot.get(root.id) ?? [];
      const isExpanded = expanded.has(root.id);
      rows.push({
        job: root,
        depth: 0,
        hasChildren: children.length > 0,
        isChild: false,
        kind: 'job',
      });
      if (isExpanded) {
        // One gesture, one expansion, both meanings: the panel first, then the
        // children still nested underneath it. Children keep their own rows
        // rather than moving inside the panel so they stay clickable, sortable
        // and visually nested exactly as before.
        rows.push({
          job: root,
          depth: 0,
          hasChildren: children.length > 0,
          isChild: false,
          kind: 'detail',
        });
        for (const child of children) {
          rows.push({
            job: child,
            depth: 1,
            hasChildren: false,
            isChild: true,
            kind: 'job',
          });
          if (expanded.has(child.id)) {
            rows.push({
              job: child,
              depth: 1,
              hasChildren: false,
              isChild: true,
              kind: 'detail',
            });
          }
        }
      }
    }
    return rows;
  });

  ngOnInit(): void {
    this.pageSizePreference.restore();
    this.route.queryParamMap.pipe(takeUntilDestroyed(this.destroyRef)).subscribe((params) => {
      // A bare /jobs is the default view — human-initiated work only, 61 of
      // 118 rows on the dev cluster — because parseJobFilters treats an absent
      // `origin` as the default rather than as "no filter". No redirect is
      // needed, and the URL stays clean.
      //
      // The default lives in the cockpit rather than in /api/jobs on purpose:
      // the API hides what a user explicitly retired (an archived project),
      // the UI hides what is merely noisy. That keeps "no filters" meaning
      // "every job you can see" for MCP, agents and API-key callers.
      const parsed = parseJobFilters(readParamMap(params));
      // The URL is the source of truth; a hand-edited or stale link degrades
      // silently rather than erroring, because parseJobFilters discards what
      // it cannot validate.
      const next =
        parsed.pageSize === DEFAULT_PAGE_SIZE && !params.has('page_size')
          ? {...parsed, pageSize: this.pageSizePreference.value()}
          : parsed;
      this.filters.set(next);
      this.searchDraft.set(next.search);
      this.load();
      this.loadFacets();
      // `?job=<id>` (the legion's job dots: legion_view_on_the_new_chat_landing.md
      // § Click) opens that job's panel. Not a filter: `search` narrows the
      // list to the job, this opens its row. Anything but a UUID is ignored.
      this.openLinkedJob(uuidParam(params.get('job')));
    });

    this.api.getSnapshotStats().subscribe((stats) => {
      if (stats) this.snapshotStats.set(stats);
    });
    this.loadProjects();

    // Poll for changes, but only on page 1. Auto-refresh plus offset paging
    // skips and duplicates rows, so past page 1 the poller is off and the UI
    // says so rather than lying quietly. WCAG 2.2.2 (Level A) also requires a
    // way to pause auto-updating content; livePaused is it.
    this.refreshInterval = setInterval(() => {
      if (this.canPoll()) {
        this.pollForChanges();
        this.reloadOpenPanels({liveOnly: true});
      }
    }, 30000);
    this.taskListInterval = setInterval(() => {
      if (this.canPoll()) this.refreshOpenTaskLists();
    }, JobListComponent.TASK_LIST_REFRESH_MS);
  }

  ngOnDestroy(): void {
    if (this.refreshInterval) {
      clearInterval(this.refreshInterval);
    }
    if (this.taskListInterval) {
      clearInterval(this.taskListInterval);
    }
    if (this.nameWatch) {
      clearTimeout(this.nameWatch);
    }
    if (this.searchDebounce) {
      clearTimeout(this.searchDebounce);
    }
    for (const interval of this.idePollingIntervals.values()) {
      clearInterval(interval);
    }
    this.idePollingIntervals.clear();
    for (const ide of this.vmIdeTabs.values()) ide.abandon();
  }

  /** Page 1, not paused, not already loading, and the tab is visible. */
  private canPoll(): boolean {
    return (
      this.filters().page === 1 &&
      !this.livePaused() &&
      !this.isLoading() &&
      !this.panelOpen() &&
      typeof document !== 'undefined' &&
      document.visibilityState === 'visible'
    );
  }

  refresh(): void {
    this.pendingNewCount.set(0);
    this.load();
    this.loadFacets();
    // The panel cache is keyed per job id and otherwise lives for the whole
    // view, so without this an explicit Refresh reloaded the rows underneath
    // an open panel while its tokens and cost stayed frozen at whatever they
    // were when it was first opened.
    this.reloadOpenPanels({liveOnly: false});
  }

  /**
   * Re-fetch the panels that are currently open.
   *
   * `liveOnly` is what separates the two callers. An explicit Refresh means
   * "show me current numbers", so it reloads every open panel. The 30s poller
   * reloads non-terminal jobs and jobs with sessions (post-call work can arrive).
   * An ordinary finished job's figures cannot change, and
   * refetching three endpoints per open panel every half minute to re-render
   * identical numbers is a poor trade.
   *
   * A panel mid-load is skipped rather than restarted — its request is already
   * newer than the data on screen.
   */
  private reloadOpenPanels(opts: {liveOnly: boolean}): void {
    const expanded = this.expandedJobIds();
    if (expanded.size === 0) return;
    const cache = this.jobDetails();
    const rows = new Map(this.jobs().map((job) => [job.id, job]));
    for (const jobId of expanded) {
      const state = cache[jobId];
      if (!state || state.loading || state.refreshing) continue;
      // Ended sessions can gain post-call answers/follow-ups, including after the
      // parent job completes. Keep their existing panel refresh alive.
      if (
        opts.liveOnly &&
        isTerminalJobStatus(rows.get(jobId)?.status) &&
        !state.sessions?.length
      ) continue;
      // Whether the reader had asked for the subtree figure; a refresh that
      // silently dropped them back to own-spend would be its own small lie.
      const wantSubtree = state.subtreeAttempted;
      this.loadJobDetail(jobId, true);
      if (wantSubtree) this.loadSubtreeUsage(jobId, true);
    }
  }

  /** How soon a step the agent ticks shows in an open panel. */
  private static readonly TASK_LIST_REFRESH_MS = 5000;
  private taskListInterval: ReturnType<typeof setInterval> | null = null;
  /** Open panels whose task list is being asked for right now. */
  private readonly taskListReads = new Set<string>();

  /**
   * Keep the task list of a running job live while its panel is open.
   *
   * One light read, between the panel's own 30s refreshes. A job that plans in
   * phases keeps no such list unless its config gives it one, so it is asked
   * again only once it has steps.
   */
  private refreshOpenTaskLists(): void {
    const running = new Set(
      this.jobs().filter((job) => job.status === 'processing').map((job) => job.id),
    );
    for (const jobId of this.expandedJobIds()) {
      const state = this.jobDetails()[jobId];
      if (!running.has(jobId) || !state || state.loading || state.refreshing) continue;
      if (this.taskListReads.has(jobId)) continue;
      if (!worksWithoutPhases(state.detail) && !state.progress?.tasks?.length) continue;
      this.taskListReads.add(jobId);
      this.api
        .getJobProgress(jobId)
        .pipe(
          takeUntilDestroyed(this.destroyRef),
          finalize(() => this.taskListReads.delete(jobId)),
        )
        .subscribe((progress) => {
          if (!progress) return;
          this.jobDetails.update((cache) => ({...cache, [jobId]: {...cache[jobId], progress}}));
        });
    }
  }

  /**
   * Fetch one page.
   *
   * A monotonic serial guards against a slow earlier response overwriting a
   * newer one — the specific race a debounced search creates, where the
   * request for "d3" can land after the request for "d30".
   */
  private load(): void {
    const serial = ++this.requestSerial;
    this.isLoading.set(true);
    const query = jobFiltersToApiQuery(this.filters()) as JobListParams;
    // The codec drops the count past page 1 because the client normally
    // carries it from page 1. A cold load of a shared deep link has no page 1
    // to have carried it from, so ask — otherwise the recipient of a "page 3"
    // link sees "76–100" with nothing to anchor it against.
    if (this.total() === null) {
      delete query['include_total'];
    }
    this.api.getJobsPage(query).subscribe({
      next: (page) => {
        if (serial !== this.requestSerial) return;
        this.reconcileRecoveryRetryRequests(page.jobs);
        this.jobs.set(page.jobs);
        this.hasMore.set(page.has_more);
        if (page.total !== null && page.total !== undefined) {
          this.total.set(page.total);
          this.totalIsCapped.set(page.total_is_capped);
        }
        if (page.as_of) this.asOf.set(page.as_of);
        this.pendingNewCount.set(0);
        this.lastUpdatedAt.set(Date.now());
        this.isLoading.set(false);
        this.watchForNewNames();
      },
      error: () => {
        if (serial === this.requestSerial) this.isLoading.set(false);
      },
    });
  }

  /**
   * Chip counts come from a second request on purpose: a facet's own filter
   * must be removed from its counts, or selecting `failed` drops every other
   * chip to (0) and the counts become worse than useless.
   */
  private loadFacets(): void {
    const {status: _status, page: _page, ...rest} = this.filters();
    this.api
      .getJobStatisticsFiltered(jobFiltersToApiQuery({...rest, status: [], page: 1}) as JobListParams)
      .subscribe((stats) => {
        if (!stats) return;
        this.statusCounts.set(stats.by_status ?? {});
        this.facetTotal.set(stats.total_jobs ?? null);
      });
  }

  private loadProjects(): void {
    this.api.getProjects().subscribe((projects) => {
      this.projectOptions.set(
        (projects ?? []).map((project) => ({value: project.id, label: this.projectNameOf(project.name, project.id)})),
      );
      this.projectRoles.set(projectRoles(projects));
    });
  }

  /** Whether this row offers the controls that change the job (a project
   *  viewer reads; the server refuses the rest, see `mayChangeJob`). */
  canChange(job: JobSummary): boolean {
    return mayChangeJob(job, this.userService.currentUser(), (id) => this.projectRoles().get(id));
  }

  /**
   * Ask the server whether page 1 has grown, without touching the rendered
   * rows. Splicing rows in would move the row under the user's cursor, and
   * every row here carries Cancel and Delete.
   */
  private pollForChanges(): void {
    const probe = {...this.filters(), page: 1, asOf: null};
    this.api.getJobsPage(jobFiltersToApiQuery(probe) as JobListParams).subscribe((page) => {
      const known = new Set(this.jobs().map((job) => job.id));
      const fresh = page.jobs.filter((job) => !known.has(job.id)).length;
      this.pendingNewCount.set(fresh);
      this.lastUpdatedAt.set(Date.now());
      if (fresh === 0) {
        // Nothing new above the fold: refresh cell state in place. Changing a
        // rendered row's contents is free; inserting above it is not.
        this.jobs.update((current) => {
          const byId = new Map(page.jobs.map((job) => [job.id, job]));
          return current.map((job) => byId.get(job.id) ?? job);
        });
      }
    });
  }

  // The server names a new job a few seconds after it is created. The 30 s
  // poll would show that name up to half a minute late, right when someone
  // has just come back from New Job and is looking at the row. So a load that
  // shows a row still waiting for its name looks again twice, soon.
  private static readonly NAME_WATCH_DELAYS_MS = [4000, 10000];
  private nameWatch: ReturnType<typeof setTimeout> | null = null;

  private watchForNewNames(attempt = 0): void {
    if (this.nameWatch) return;
    const delay = JobListComponent.NAME_WATCH_DELAYS_MS[attempt];
    if (delay === undefined || !this.jobs().some((job) => jobMayStillBeNamed(job))) return;
    this.nameWatch = setTimeout(() => {
      this.nameWatch = null;
      if (this.canPoll()) this.pollForChanges();
      this.watchForNewNames(attempt + 1);
    }, delay);
  }

  readonly jobName = jobDisplayName;
  readonly jobNameSuggestion = jobNameSuggestion;
  readonly jobTitleMaxLength = JOB_TITLE_MAX_LENGTH;

  /** Rename from the row's pencil: shown at once, put back if the server refuses. */
  onRenameJob(job: JobSummary, title: string): void {
    const previous = job.title ?? null;
    this.setJobTitle(job.id, title);
    this.api.renameJob(job.id, title).subscribe((renamed) => {
      this.setJobTitle(job.id, renamed ? renamed.title : previous);
    });
  }

  private setJobTitle(jobId: string, title: string | null): void {
    this.jobs.update((current) => current.map((job) => (job.id === jobId ? {...job, title} : job)));
  }

  showNewJobs(): void {
    this.pendingNewCount.set(0);
    this.patchFilters({asOf: null, page: 1});
  }

  toggleLive(): void {
    this.livePaused.update((paused) => !paused);
  }

  // ---------------------------------------------------------------- filters

  /** Every filter change resets to page 1 — offset arithmetic under changed
   *  filters lands somewhere arbitrary. */
  patchFilters(patch: Partial<JobListFilters>): void {
    const next: JobListFilters = {...this.filters(), ...patch};
    if (!('page' in patch)) next.page = 1;
    this.writeUrl(next, {replaceUrl: false});
  }

  toggleStatus(status: string): void {
    const current = this.filters().status;
    this.patchFilters({
      status: current.includes(status)
        ? current.filter((value) => value !== status)
        : [...current, status],
    });
  }

  onSearchInput(value: string): void {
    this.searchDraft.set(value);
    if (this.searchDebounce) clearTimeout(this.searchDebounce);
    // House idiom: a cleared setTimeout, not rxjs. replaceUrl while typing so
    // the back button does not step through every keystroke.
    this.searchDebounce = setTimeout(() => {
      this.searchDebounce = null;
      this.writeUrl({...this.filters(), search: value, page: 1}, {replaceUrl: true});
    }, 250);
  }

  onRemoveToken(token: JobFilterToken): void {
    this.writeUrl(removeFilterToken(this.filters(), token), {replaceUrl: false});
  }

  onClearAll(): void {
    this.searchDraft.set('');
    this.writeUrl(clearJobFilters(this.filters()), {replaceUrl: false});
  }

  goToPage(page: number): void {
    if (page < 1) return;
    // Freeze the window as soon as the user leaves page 1, so rows inserted
    // while they page cannot shift the offset underneath them.
    const asOf = page > 1 ? (this.filters().asOf ?? this.asOf()) : null;
    this.writeUrl({...this.filters(), page, asOf}, {replaceUrl: false});
    this.tableTop()?.nativeElement.focus?.();
  }

  onPageSizeChange(pageSize: number): void {
    this.pageSizePreference.set(pageSize);
    this.writeUrl(setPageSize(this.filters(), pageSize), {replaceUrl: false});
  }

  /**
   * The URL is the source of truth: write it and let the queryParamMap
   * subscription drive state, so a reload, a shared link and an in-app
   * interaction all take exactly the same path.
   */
  private writeUrl(next: JobListFilters, opts: {replaceUrl: boolean}): void {
    this.router.navigate([], {
      relativeTo: this.route,
      queryParams: jobFiltersToQueryParams(next),
      queryParamsHandling: 'merge',
      replaceUrl: opts.replaceUrl,
    });
  }

  /** Delegates to the shared helper — this was copy-pasted in two
   *  components before the job tool card became the third consumer. */
  jobStatusTone(status: string): BadgeTone {
    return sharedJobStatusTone(status);
  }

  effectiveJobStatus(job: JobSummary): string {
    return effectiveJobStatus(job);
  }

  isBlockedUndelivered(job: JobSummary): boolean {
    return job.completion_outcome_kind === 'blocked_undelivered';
  }

  workspaceContractSummary(job: JobSummary): string {
    return formatWorkspaceContractSummary(job, this.transloco);
  }

  workspaceContractWarns(job: JobSummary): boolean {
    return warnsForWorkspaceContract(job);
  }

  workspaceContractTitle(job: JobSummary): string {
    return formatWorkspaceContractTitle(job, this.transloco);
  }

  selectJob(jobId: string): void {
    this.selectedJobId.set(jobId);
  }

  /** The `?job=` the panel was last opened for: a later filter change keeps
   *  the parameter in the URL (`merge`), and must not reopen a panel the
   *  reader has closed since. */
  private linkedJobOpened: string | null = null;

  /**
   * Open the panel a link names (`?job=<id>`), once per id. The row is
   * selected and marked expanded at once; its panel draws when the list
   * brings the row, and its detail loads now.
   */
  private openLinkedJob(jobId: string | null): void {
    if (jobId === null || jobId === this.linkedJobOpened) return;
    this.linkedJobOpened = jobId;
    this.selectJob(jobId);
    if (!this.expandedJobIds().has(jobId)) this.toggleExpand(jobId);
  }

  /**
   * Clicking anywhere on a row opens its detail panel.
   *
   * The chevron stays — it is the only keyboard-reachable way in (a `<tr>` with
   * a click handler is not focusable) and it carries the expanded/collapsed
   * state for screen readers. It stops propagation, so a click on it toggles
   * once rather than twice.
   *
   * A drag that selected text is not a click: the job id sits in the row and
   * people copy it constantly, so selecting it must not toggle the panel
   * underneath their cursor.
   */
  onRowClick(jobId: string, event?: MouseEvent): void {
    this.selectJob(jobId);
    if (event && this.hasTextSelection()) return;
    this.toggleExpand(jobId);
  }

  private hasTextSelection(): boolean {
    const selection = typeof window === 'undefined' ? null : window.getSelection();
    return !!selection && !selection.isCollapsed && selection.toString().trim().length > 0;
  }

  toggleExpand(jobId: string): void {
    const current = this.expandedJobIds();
    const next = new Set(current);
    if (next.has(jobId)) {
      next.delete(jobId);
    } else {
      next.add(jobId);
      this.loadJobDetail(jobId);
    }
    this.expandedJobIds.set(next);
  }

  /**
   * Fetch the three things the list row cannot supply, once per job.
   *
   * Runs them concurrently rather than in sequence — a panel that appears in
   * three steps reads as broken — and each call already degrades to null on
   * error inside ApiService, so one failing source still renders the rest. Only
   * a total failure sets `error`.
   *
   * A refresh leaves the panel showing what it has until the answers land, and
   * a source that fails on refresh keeps its last answer. Resetting to the
   * first-load state swapped the figures for a spinner on every 30s poll, which
   * made an open panel blink and shift the rows beneath it.
   */
  private loadJobDetail(jobId: string, refresh = false): void {
    const previous = this.jobDetails()[jobId];
    if (previous && !refresh) return; // cached, including a failed attempt
    this.jobDetails.update((cache) => ({
      ...cache,
      [jobId]: previous
        ? {...previous, refreshing: true}
        : {
            loading: true,
            error: false,
            detail: null,
            usage: null,
            progress: null,
            usageSubtree: null,
            loadingSubtree: false,
            subtreeAttempted: false,
            subjobs: null,
            subagents: null,
            sessions: null,
          },
    }));
    forkJoin({
      detail: this.api.getJob(jobId),
      usage: this.api.getJobUsage(jobId),
      progress: this.api.getJobProgress(jobId),
      // Fetched eagerly, unlike the subtree cost figure. That one is lazy
      // because most jobs are leaves and its answer usually repeats what is
      // already on screen; this one is the opposite — the reader cannot know
      // to ask for it, and for a `waiting` parent it is the single thing that
      // explains the status they opened the panel to understand.
      subjobs: this.api.getJobSubjobs(jobId),
      subagents: this.api.getJobSubagents(jobId),
      sessions: this.liveSessionService.getSessions(jobId).pipe(catchError(() => of(null))),
    })
      .pipe(takeUntilDestroyed(this.destroyRef))
      .subscribe((result) => {
        this.jobDetails.update((cache) => {
          const prior = cache[jobId];
          const detail = result.detail ?? prior?.detail ?? null;
          const usage = result.usage ?? prior?.usage ?? null;
          const progress = result.progress ?? prior?.progress ?? null;
          const subjobs = result.subjobs?.subjobs ?? prior?.subjobs ?? null;
          const subagents = result.subagents?.subagents ?? prior?.subagents ?? null;
          return {
            ...cache,
            [jobId]: {
              ...prior,
              loading: false,
              refreshing: false,
              error: !detail && !usage && !progress && !subjobs && !subagents,
              detail,
              usage,
              progress,
              subjobs,
              subagents,
              sessions: result.sessions?.sessions ?? prior?.sessions ?? null,
            },
          };
        });
      });
  }

  /**
   * Fetch the subtree figure for one job, once, when the panel asks for it.
   *
   * Not fetched alongside the other three: most jobs are leaves, and a request
   * whose answer equals the one already on screen is pure waste. A parent's tree
   * can be many times its own spend, so the toggle is worth the extra call when
   * someone actually reaches for it.
   *
   * A refresh re-asks quietly, keeping the figure on screen like the panel does.
   */
  loadSubtreeUsage(jobId: string, refresh = false): void {
    const state = this.jobDetails()[jobId];
    // `subtreeAttempted`, not `usageSubtree`: a failed call leaves the data null
    // and a data-keyed guard would then refetch on every click.
    if (!state || (state.subtreeAttempted && !refresh)) return;
    if (!refresh) {
      this.jobDetails.update((cache) => ({
        ...cache,
        [jobId]: {...cache[jobId], loadingSubtree: true, subtreeAttempted: true},
      }));
    }
    this.api
      .getJobUsage(jobId, true)
      .pipe(takeUntilDestroyed(this.destroyRef))
      .subscribe((usageSubtree) => {
        this.jobDetails.update((cache) => ({
          ...cache,
          [jobId]: {
            ...cache[jobId],
            loadingSubtree: false,
            usageSubtree: usageSubtree ?? cache[jobId]?.usageSubtree ?? null,
          },
        }));
      });
  }

  isExpanded(jobId: string): boolean {
    return this.expandedJobIds().has(jobId);
  }

  getWorkspaceUrl(job: JobSummary): string | null {
    return jobWorkspaceUrl(job, environment.giteaUrl);
  }

  openWorkspace(job: JobSummary): void {
    const url = this.getWorkspaceUrl(job);
    if (!url) return;
    // Ensure Gitea access is granted (may have been skipped at job creation
    // if user hadn't logged into Gitea yet), then navigate.
    this.api.ensureWorkspaceAccess(job.id).subscribe(() => {
      window.open(url, '_blank');
    });
  }

  hasLiveVm(job: JobSummary): boolean {
    return job.status === 'processing';
  }

  canOpenIde(job: JobSummary): boolean {
    // Show IDE button only on root jobs (subjobs share the parent's workspace)
    if (job.parent_job_id) return false;
    // Show if: a VM job's lifecycle, live VM, snapshot available, or has Gitea
    // repo. A container job has a lifecycle state too, so the tier comes from
    // the contract, never from the state.
    return (jobRunsInVm(job) && job.workspace_lifecycle != null && job.workspace_lifecycle.state !== 'unsupported') ||
      this.hasLiveVm(job) || job.snapshot_status === 'available' || !!job.repo_name;
  }

  openIde(jobId: string): void {
    const job = this.jobs().find(item => item.id === jobId);
    if (jobRunsInVm(job) && job?.workspace_lifecycle && job.workspace_lifecycle.state !== 'unsupported') {
      this.openVmIde(jobId);
      return;
    }
    // Mark as loading
    const next = new Set(this.ideLoadingJobIds());
    next.add(jobId);
    this.ideLoadingJobIds.set(next);

    // First check current session status
    this.api.getIdeSession(jobId).subscribe((result) => {
      if (!result) {
        this.removeIdeLoading(jobId);
        return;
      }

      if (result.status === 'active' || result.status === 'idle') {
        // Already active — open directly
        this.removeIdeLoading(jobId);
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
        // Already restoring (started from another tab) — just poll
        this.pollIdeSession(jobId);
        return;
      }

      // unavailable or other — stop loading. Say why when the orchestrator
      // told us; a button that silently does nothing reads as a broken page.
      this.removeIdeLoading(jobId);
      if (result.error) this.toast.warning(result.error);
    });
  }

  /** What the person has to know of the files in the IDE (`ideSourceNote`). It
   *  opens in another tab, so the note stays until it is dismissed. */
  private noteIdeSource(result: IdeSessionStatus): void {
    const note = ideSourceNote(result, this.transloco);
    if (note) this.toast.info(note, {duration: 0});
  }

  private startIde(jobId: string, again = false): void {
    this.api.startIdeSession(jobId).subscribe((startResult) => {
      if (!startResult || startResult.status === 'unavailable' || startResult.status === 'failed') {
        this.removeIdeLoading(jobId);
        if (startResult?.error) this.toast.warning(startResult.error);
        return;
      }
      // Poll until active
      this.pollIdeSession(jobId, again);
    });
  }

  /** The tab is opened in the click and waits there until the VM is awake. */
  private openVmIde(jobId: string): void {
    const tab = reserveVmIdeTab(this.transloco.translate('jobs.lifecycle.wakingTab'));
    if (!tab) {
      this.toast.warning(this.transloco.translate('jobs.lifecycle.popupBlocked'));
      return;
    }
    this.vmIdeTabs.get(jobId)?.abandon();
    const ide = new VmIdeTab(jobId, tab, {
      open: () => this.api.startIdeSession(jobId),
      start: leaseId => this.api.startIdeSession(jobId, leaseId),
      status: leaseId => this.api.getIdeSession(jobId, leaseId),
      close: leaseId => this.api.closeVmIdeLease(jobId, leaseId),
    }, messageKey => {
      this.vmIdeTabs.delete(jobId);
      this.removeIdeLoading(jobId);
      if (messageKey) this.toast.warning(this.transloco.translate(messageKey));
    });
    this.vmIdeTabs.set(jobId, ide);
    const next = new Set(this.ideLoadingJobIds());
    next.add(jobId);
    this.ideLoadingJobIds.set(next);
    ide.start();
  }

  readonly lifecycleReasonKey = workspaceLifecycleReasonKey;

  private pollIdeSession(jobId: string, startedAgain = false): void {
    // Clear any existing poll for this job
    const existing = this.idePollingIntervals.get(jobId);
    if (existing) clearInterval(existing);

    let attempts = 0;
    const stop = () => {
      clearInterval(interval);
      this.idePollingIntervals.delete(jobId);
    };
    const giveUp = () => {
      this.removeIdeLoading(jobId);
      this.toast.warning(this.transloco.translate('jobs.lifecycle.wakeTimedOut'));
    };
    const interval = setInterval(() => {
      if (++attempts > 100) {
        stop();
        giveUp();
        return;
      }
      this.api.getIdeSession(jobId).subscribe((result) => {
        // An answer that outlived its poll must not start or open anything.
        if (!result || this.idePollingIntervals.get(jobId) !== interval) return;

        if (result.status === 'active' || result.status === 'idle') {
          stop();
          this.removeIdeLoading(jobId);
          if (result.code_server_url) {
            window.open(result.code_server_url, '_blank');
          }
          this.noteIdeSource(result);
        } else if (result.status === 'failed' || result.status === 'unavailable') {
          stop();
          this.removeIdeLoading(jobId);
          if (result.error) this.toast.warning(result.error);
        } else if (result.status === 'available' && result.snapshot_type === 'workspace') {
          // The job's own workspace fell asleep after the click: nothing is
          // being prepared any more. Start it once more, never in a loop. Any
          // other `available` is an IDE Pod that does not exist yet.
          stop();
          if (startedAgain) giveUp();
          else this.startIde(jobId, true);
        }
        // else 'restoring', or 'available' until the IDE's Pod exists — keep polling
      });
    }, 3000);

    this.idePollingIntervals.set(jobId, interval);
  }

  private removeIdeLoading(jobId: string): void {
    const next = new Set(this.ideLoadingJobIds());
    next.delete(jobId);
    this.ideLoadingJobIds.set(next);
  }

  /**
   * Open a subjob picked from a panel's roster.
   *
   * The reader stays on the list. If the subjob also happens to be on screen as
   * a row — which it is once the reader has widened the origin filter — its
   * panel opens too, so the click lands somewhere visible rather than only
   * changing state the workbench can see.
   */
  openSubjob(jobId: string): void {
    this.data.setCurrentJob(jobId);
    this.selectJob(jobId);
    if (!this.jobs().some((job) => job.id === jobId)) return;
    if (!this.expandedJobIds().has(jobId)) this.toggleExpand(jobId);
  }

  /**
   * Bring hidden subjobs back as real list rows.
   *
   * Adds `subjob` to the origin filter rather than clearing it: the reader
   * asked to see subjobs, not to also unhide automation, loop, officer and
   * bench work. The filter chips then say so, and the change is in the URL like
   * every other filter, so it is shareable and reversible by the back button.
   */
  revealSubjobRows(): void {
    const current = this.filters().origin;
    if (current.length === 0 || current.includes('subjob')) return;
    this.patchFilters({origin: [...current, 'subjob']});
  }

  /** "Open in Workbench": the workbench takes its job from the URL. */
  viewJob(jobId: string): void {
    this.router.navigate(['/workbench'], {queryParams: {job: jobId}});
  }

  /** Open the create form (full page, mirrors Sessions' "New Session"). */
  goToCreate(): void {
    this.router.navigate(['/jobs/new']);
  }

  /**
   * Open the review queue with no job preselected — the review page then
   * auto-selects the first pending_review job. Clearing the current job
   * avoids landing on a previously-viewed (non-pending) job.
   */
  goToReview(): void {
    this.data.setCurrentJob(null);
    this.router.navigate(['/jobs/review']);
  }

  /** Ended without a result to approve: `completed` has its own button. */
  protected isStoppedJob(job: JobSummary): boolean {
    return job.status !== 'completed' && isTerminalJobStatus(job.status);
  }

  reviewJob(jobId: string): void {
    this.data.setCurrentJob(jobId);
    this.selectedJobId.set(jobId);
    this.router.navigate(['/jobs/review'], {queryParams: {job: jobId}});
  }

  /**
   * Jump to the job's open sudo/VM-upgrade request in the inbox (same
   * deep-link the notification email uses). Shown in place of Resume while
   * an approval is pending — resuming an approval-blocked job does nothing;
   * the approve/deny decision is what drives it.
   */
  goToApproveRequest(job: JobSummary): void {
    const queryParams = job.pending_approval_request_id
      ? { sudo: job.pending_approval_request_id }
      : undefined;
    this.router.navigate(['/inbox'], { queryParams });
  }

  pauseJob(jobId: string): void {
    this.api.pauseJob(jobId).subscribe((result) => {
      if (result) {
        this.refresh();
      }
    });
  }

  cancelJob(jobId: string): void {
    const next = new Set(this.cancelingJobIds());
    next.add(jobId);
    this.cancelingJobIds.set(next);

    this.api.cancelJob(jobId).subscribe({
      next: (result) => {
        this.removeCanceling(jobId);
        if (result) this.refresh();
      },
      error: () => this.removeCanceling(jobId),
    });
  }

  private removeCanceling(jobId: string): void {
    const next = new Set(this.cancelingJobIds());
    next.delete(jobId);
    this.cancelingJobIds.set(next);
  }

  resumeJob(jobId: string): void {
    const job = this.jobs().find(row => row.id === jobId);
    // The row can change between render and click (a VM creation stops
    // asking for a retry, a workspace leaves attention).
    if (job && !canResumeFromJobsList(job)) return;
    this.api
      .resumeJob(jobId, undefined, undefined, {unsaved: () => this.unsavedResumeJobId.set(jobId)})
      // After a refusal too: the job may stand differently by now.
      .subscribe(() => this.refresh());
  }

  /** The person gave the unsaved files up: the job starts again from Git. */
  resumeWithoutUnsavedFiles(): void {
    const jobId = this.unsavedResumeJobId();
    this.unsavedResumeJobId.set(null);
    if (jobId === null) return;
    // Refreshed on a refusal too: the kept workspace may be going by then.
    this.api
      .resumeJob(jobId, undefined, undefined, {discard: true})
      .subscribe(() => this.refresh());
  }

  retryWorkspaceRecovery(job: JobSummary): void {
    const recovery = job.workspace_recovery;
    if (!recovery?.retryable) return;
    let pending = this.recoveryRetryRequests.get(recovery.operation_id);
    if (!pending || pending.jobId !== job.id) {
      pending = {jobId: job.id, requestId: newRequestId()};
      this.recoveryRetryRequests.set(recovery.operation_id, pending);
    }
    this.api
      .retryWorkspaceRecovery(job.id, recovery.operation_id, pending.requestId)
      .subscribe(() => this.refresh());
  }

  private reconcileRecoveryRetryRequests(jobs: JobSummary[]): void {
    if (this.recoveryRetryRequests.size === 0) return;
    const displayed = new Map(jobs.map((job) => [job.id, job]));
    for (const [operationId, pending] of this.recoveryRetryRequests) {
      const job = displayed.get(pending.jobId);
      if (job && job.workspace_recovery?.operation_id !== operationId) {
        this.recoveryRetryRequests.delete(operationId);
      }
    }
  }

  askDelete(job: JobSummary): void {
    this.pendingJob.set(job);
    this.confirmDeleteOpen.set(true);
  }

  askCancel(job: JobSummary): void {
    this.pendingJob.set(job);
    this.confirmCancelOpen.set(true);
  }

  onConfirmDelete(): void {
    const job = this.pendingJob();
    this.confirmDeleteOpen.set(false);
    if (job) this.deleteJob(job.id);
  }

  onConfirmCancel(): void {
    const job = this.pendingJob();
    this.confirmCancelOpen.set(false);
    if (job) this.cancelJob(job.id);
  }

  deleteJob(jobId: string): void {
    this.api.deleteJob(jobId).subscribe((result) => {
      if (result) {
        this.refresh();
        if (this.selectedJobId() === jobId) {
          this.selectedJobId.set(null);
        }
      }
    });
  }

  togglePromote(jobId: string): void {
    if (this.promoteJobId() === jobId) {
      this.promoteJobId.set(null);
    } else {
      this.promoteJobId.set(jobId);
      this.promoteName.set('');
      this.promoteDescription.set('');
      this.promoteGoal.set('');
    }
  }

  submitPromote(jobId: string): void {
    const name = this.promoteName().trim();
    if (!name) return;
    const userId = this.userService.currentUserId();
    if (!userId) return;

    this.api.promoteJob(jobId, {
      name,
      description: this.promoteDescription().trim() || undefined,
      goal: this.promoteGoal().trim() || undefined,
      user_id: userId,
    }).subscribe((result) => {
      if (result) {
        this.promoteJobId.set(null);
        this.refresh();
      }
    });
  }

  /**
   * Export (copy the deliverables into a cloud folder) — deliberately does NOT
   * open the folder. The export routinely takes >5s, which is the lifetime of
   * the browser's transient user activation, so a `window.open` in this
   * callback gets swallowed by the popup blocker. Opening is a second, separate
   * click on the button this refresh reveals ({@link openExportedFolder}).
   */
  exportJobToSharedFolder(jobId: string): void {
    const next = new Set(this.exportingJobIds());
    next.add(jobId);
    this.exportingJobIds.set(next);

    this.api.exportJobToSharedFolder(jobId).subscribe({
      next: (result) => {
        this.removeExporting(jobId);
        if (result) {
          // Re-fetch so exported_at / exported_folder_url land on the row and
          // the button flips to "Open cloud folder".
          this.refresh();
        }
      },
      error: () => this.removeExporting(jobId),
    });
  }

  /** Save the job's run record to the device; the service toasts a failure. */
  downloadRunRecord(jobId: string): void {
    void this.runRecords.download('job', jobId);
  }

  /** Template binding for {@link jobCloudAction}. */
  cloudAction(job: JobSummary): JobCloudAction {
    return jobCloudAction(job);
  }

  /** Open an already-exported job's cloud folder. Runs synchronously inside
   *  the click handler, so the browser still sees user activation and won't
   *  treat the new tab as an unsolicited popup. */
  openExportedFolder(job: JobSummary): void {
    const url = job.exported_folder_url;
    if (url) {
      window.open(url, '_blank', 'noopener');
    }
  }

  private removeExporting(jobId: string): void {
    const next = new Set(this.exportingJobIds());
    next.delete(jobId);
    this.exportingJobIds.set(next);
  }

  getUserColor(userId?: string | null): string | null {
    if (!userId) return null;
    const user = this.userService.users().find((u) => u.id === userId);
    return user?.avatar_color ?? null;
  }

  getUserName(userId?: string | null): string {
    if (!userId) return 'Unassigned';
    const user = this.userService.users().find((u) => u.id === userId);
    return user?.display_name ?? 'Unknown';
  }

  truncatePrompt(prompt: string | undefined, maxLength: number = 80): string {
    if (!prompt) {
      return '';
    }
    if (prompt.length <= maxLength) {
      return prompt;
    }
    return prompt.slice(0, maxLength) + '...';
  }

  /**
   * Children of a display root, as the server resolved them.
   *
   * This is the FILTERED count: siblings the filter excluded are not here,
   * and are not counted. A bare unfiltered count would make the expander lie
   * about what it is going to reveal.
   */
  getChildCount(parentId: string): number {
    return this.jobs().filter(
      (job) => job.is_display_root === false && job.display_root_id === parentId,
    ).length;
  }

  formatDate(dateString: string): string {
    const date = new Date(dateString);
    return date.toLocaleDateString(this.transloco.getActiveLang(), {
      day: '2-digit',
      month: 'short',
      hour: '2-digit',
      minute: '2-digit',
      hour12: false,
    });
  }

  formatBytes(bytes: number): string {
    if (bytes === 0) return '0 B';
    const units = ['B', 'KB', 'MB', 'GB', 'TB'];
    const i = Math.floor(Math.log(bytes) / Math.log(1024));
    return `${(bytes / Math.pow(1024, i)).toFixed(1)} ${units[i]}`;
  }
}
