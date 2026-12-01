import { NgTemplateOutlet } from '@angular/common';
import { Component, DestroyRef, computed, effect, inject, signal, untracked } from '@angular/core';
import { AuditTraceService, isOpenAuditEntry } from '../../../core/services/audit-trace.service';
import { DataService } from '../../../core/services/data.service';
import { JobContextService } from '../../../core/services/job-context.service';
import { LiveTailService } from '../../../core/services/live-tail.service';
import { TraceViewService } from '../../../core/services/trace-view.service';
import { RequestService } from '../../services/request.service';
import { AuditEntry, AuditRowKind, AuditStepType } from '../../../core/models/audit.model';
import { TOOL_CATEGORIES, isMemoryStep } from '../../../core/services/audit-kinds';
import { AppSpinnerComponent } from '../../../ui/spinner';
import { AppIdComponent } from '../../../ui/id';
import { AppIconButtonComponent } from '../../../ui/icon-button';
import { LiveEndDirective } from '../live-end/live-end.directive';
import { NewRowsPillComponent } from '../new-rows-pill/new-rows-pill.component';
import {
  MemoryGroupView,
  MemoryRowView,
  TraceItem,
  describeMemoryGroup,
  describeMemoryRow,
  groupMemoryRuns,
} from './memory-rows';

/** The badge colour of memory rows, and of their filter chip. */
const MEMORY_COLOR = 'var(--cat-8)';

/**
 * Agent Activity component — the agent execution trace.
 *
 * Shows chronological agent steps with server-side filtering and expandable
 * detail. Backed by {@link AuditTraceService}: lean rows are fetched a page at a
 * time (infinite scroll), and a step's heavy detail (tool arguments, error
 * traceback, in-state message count) is lazy-loaded only on expand. No eager
 * download, no IndexedDB, no slider — see
 * knowledge-base/knowledge/features/debug_audit_view_refactor.md (Phase 2).
 *
 * While the job runs and AUTO is on, the list follows it: the panel hands its
 * trace to {@link LiveTailService}, `appLiveEnd` keeps a reader who is at the
 * live end there, and a reader who scrolled away keeps their place and gets
 * the "N new" pill.
 *
 * Memory rows are half of many jobs' lists. Each says in its one line what
 * memory did (memory-rows.ts), and a run of them between two other rows is
 * folded into one "MEMORY ×N" row until the reader opens it. The fold is made
 * here, over the rows as they are listed: it holds in both sort orders, over
 * pages, under the filter, and for a run that grows while the job runs.
 */
@Component({
  selector: 'app-agent-activity',
  standalone: true,
  imports: [
    NgTemplateOutlet,
    AppSpinnerComponent,
    AppIdComponent,
    AppIconButtonComponent,
    LiveEndDirective,
    NewRowsPillComponent,
  ],
  template: `
    <div class="activity-container">
      <!-- Filter Bar -->
      <div class="filter-bar">
        <!-- One chip per row type. They combine: a row is listed when its
             type is shown. The server filters, so the count is of what is
             listed. -->
        <button
          class="filter-btn"
          [class.active]="view.hidden().size === 0"
          [attr.aria-pressed]="view.hidden().size === 0"
          title="Show every row type"
          (click)="view.showAll()"
        >
          All
        </button>
        @for (chip of chips; track chip.kind) {
          <button
            class="filter-btn kind-chip"
            [class.active]="!view.hidden().has(chip.kind)"
            [attr.aria-pressed]="!view.hidden().has(chip.kind)"
            [attr.data-kind]="chip.kind"
            [title]="chip.title + '. Click: hide or show. Shift+click: only these.'"
            (click)="onChip(chip.kind, $event)"
          >
            <span class="kind-swatch" [style.background]="chip.color"></span>{{ chip.label }}
          </button>
        }
        <button
          class="sort-btn"
          (click)="view.toggleOrder()"
          [title]="view.order() === 'asc' ? 'Oldest first — click to show newest first' : 'Newest first — click to show oldest first'"
        >
          {{ view.order() === 'asc' ? '↑ Oldest' : '↓ Newest' }}
        </button>
        <span class="entry-count">{{ trace.rows().length }}/{{ trace.total() }}</span>
        @if (trace.jobId()) {
          <app-icon-button
            variant="ghost"
            size="sm"
            ariaLabel="Refresh"
            tooltip="Refresh"
            [loading]="trace.refreshing()"
            (clicked)="trace.refresh()"
          >
            ↻
          </app-icon-button>
        }
      </div>

      <!-- Loading State (first page) -->
      @if (trace.loading()) {
        <div class="loading-overlay">
          <app-spinner size="lg" tone="accent" />
        </div>
      }

      <!-- Error State -->
      @if (trace.error()) {
        <div class="error-state">
          <span>{{ trace.error() }}</span>
          <button (click)="trace.refresh()">Retry</button>
        </div>
      }

      <!-- Empty State -->
      @if (!trace.loading() && !trace.error() && trace.rows().length === 0 && trace.jobId()) {
        <div class="empty-state">
          <span class="empty-icon">&#x1F4C4;</span>
          @if (view.hidden().size === chips.length) {
            <span>Every row type is hidden</span>
            <span class="empty-hint">Switch a type on, or press All</span>
          } @else if (view.hidden().size > 0) {
            <span>This job has no rows of the types shown</span>
            <span class="empty-hint">Switch another type on, or press All</span>
          } @else {
            <span>No audit entries for this job</span>
          }
        </div>
      }

      <!-- No Job Selected -->
      @if (!trace.jobId() && !trace.loading()) {
        <div class="empty-state">
          <span class="empty-icon">&#x1F50D;</span>
          <span>Select a job from the timeline bar</span>
          <span class="empty-hint">Use the job dropdown at the top to select a job</span>
        </div>
      }

      <!-- Entry List (infinite scroll) -->
      @if (trace.rows().length > 0) {
        <div class="entry-list" [appLiveEnd]="trace" #live="liveEnd" (scroll)="onScroll($event)">
          @for (item of items(); track item.key) {
            @if (item.kind === 'memory-group') {
              <!-- A run of memory rows, folded into one until it is opened. -->
              @let group = groupView(item.rows);
              @let open = isGroupOpen(item.rows);
              <div
                class="entry-group"
                [class.expanded]="open"
                [attr.data-rows]="item.rows.length"
                [style.border-left-color]="memoryColor"
              >
                <div
                  class="entry-header group-header"
                  role="button"
                  tabindex="0"
                  [attr.aria-expanded]="open"
                  [title]="open ? 'Fold these memory rows' : 'Show these memory rows'"
                  (click)="toggleGroup(item.rows)"
                  (keydown.enter)="toggleGroup(item.rows)"
                >
                  <span class="group-steps">#{{ group.firstStep }}–{{ group.lastStep }}</span>
                  <span class="step-badge" [style.background]="memoryColor">MEMORY ×{{ item.rows.length }}</span>
                  <span class="row-summary" [title]="group.summary">{{ group.summary }}</span>
                  @if (group.failed > 0) {
                    <span class="failed-tag">{{ group.failed }} with errors</span>
                  }
                  <span class="timestamp">{{ formatTime(item.rows[0].timestamp) }}</span>
                  <span class="expand-icon">{{ open ? '&#x25BC;' : '&#x25B6;' }}</span>
                </div>
                @if (open) {
                  <div class="group-rows">
                    @for (entry of item.rows; track entry._id) {
                      <ng-container [ngTemplateOutlet]="row" [ngTemplateOutletContext]="{ $implicit: entry }" />
                    }
                  </div>
                }
              </div>
            } @else {
              <ng-container [ngTemplateOutlet]="row" [ngTemplateOutletContext]="{ $implicit: item.entry }" />
            }
          }

          <!-- Infinite-scroll footer -->
          @if (trace.loadingMore()) {
            <div class="load-more">
              <app-spinner size="sm" tone="accent" />
              <span>Loading more...</span>
            </div>
          } @else if (trace.hasMore()) {
            <button class="load-more-btn" (click)="trace.loadMore()">
              Load more ({{ trace.total() - trace.rows().length - trace.newCount() }} remaining)
            </button>
          }
        </div>

        <!-- Rows that arrived while the reader was away from the live end -->
        @if (trace.newCount() > 0) {
          <app-new-rows-pill
            [edge]="trace.liveEdge()"
            [label]="trace.newCount() + ' new'"
            (clicked)="live.jump()"
          />
        }
      }
    </div>

    <!-- One row of the list, alone or inside an opened memory group. -->
    <ng-template #row let-entry>
      @let memory = memoryView(entry);
      <div
        class="entry-item"
        [class.expanded]="isExpanded(entry._id)"
        [class.phase-strategic]="showPhase() && entry.phase === 'strategic'"
        [class.phase-tactical]="showPhase() && entry.phase === 'tactical'"
        [style.border-left-color]="getStepColor(entry.step_type, entry)"
      >
        <div class="entry-header" (click)="toggleExpanded(entry)">
          <span class="step-number">#{{ entry.step_number }}</span>
          <span class="step-badge" [style.background]="getStepColor(entry.step_type, entry)">
            {{ getStepBadge(entry.step_type, entry) }}
          </span>
          @if (memory) {
            <!-- A memory row says what memory did; the node that wrote it is in its details. -->
            <span class="node-name row-summary" [title]="memory.op + ': ' + memory.summary">
              <span class="memory-op">{{ memory.op }}</span>
              {{ memory.summary }}
            </span>
          } @else {
            <span class="node-name" [title]="rowName(entry)">{{ rowName(entry) }}</span>
          }
          @if (hasFailed(entry, memory)) {
            <span class="failed-tag">failed</span>
          }
          @if (isPending(entry)) {
            <span class="pending-indicator">pending...</span>
          }
          @if (entry.latency_ms) {
            <span class="latency">{{ formatLatency(entry.latency_ms) }}</span>
          }
          <span class="timestamp">{{ formatTime(entry.timestamp) }}</span>
          <span class="expand-icon">{{ isExpanded(entry._id) ? '&#x25BC;' : '&#x25B6;' }}</span>
        </div>

        @if (isExpanded(entry._id)) {
          @let detail = trace.detailFor(entry);
          <div class="entry-details">
            <!-- Memory Details: what the row's payload says -->
            @if (memory) {
              @for (line of memory.details; track $index) {
                <div class="detail-section memory-detail">
                  <span class="detail-label">{{ line.label }}:</span>
                  @if (line.id) {
                    <app-id [value]="line.value" [copyable]="true" />
                  } @else {
                    <span class="detail-value" [class.error]="line.error">{{ line.value }}</span>
                  }
                </div>
              }
              <div class="detail-section memory-detail">
                <span class="detail-label">Node:</span>
                <span class="detail-value mono">{{ entry.node_name }}</span>
              </div>
            }

            <!-- Initialize Step Details -->
            @if (detail.step_type === 'initialize') {
              @if (hasWorkspace(detail)) {
                <div class="detail-section">
                  <span class="detail-label">Workspace:</span>
                  <span class="detail-value">{{ getWorkspaceCreated(detail) ? 'Created' : 'Existing' }}</span>
                </div>
              }
              @if (hasPhaseAlternation(detail)) {
                <div class="detail-section">
                  <span class="detail-label">Phase Alt:</span>
                  <span class="detail-value mono">enabled</span>
                </div>
                @if (getStrategicTodosCount(detail)) {
                  <div class="detail-section">
                    <span class="detail-label">Todos:</span>
                    <span class="detail-value mono">{{ getStrategicTodosCount(detail) }} strategic todos loaded</span>
                  </div>
                }
                @if (getInstructionsLength(detail)) {
                  <div class="detail-section">
                    <span class="detail-label">Instructions:</span>
                    <span class="detail-value mono">{{ getInstructionsLength(detail) }} chars</span>
                  </div>
                }
              }
            }

            <!-- LLM Details (combined call + response) -->
            @if (detail.step_type === 'llm' && detail.llm) {
              @if (detail.llm.model) {
                <div class="detail-section">
                  <span class="detail-label">Model:</span>
                  <span class="detail-value mono">{{ detail.llm.model }}</span>
                </div>
              }
              @if (getInputMessageCount(detail)) {
                <div class="detail-section">
                  <span class="detail-label">Input:</span>
                  <span class="detail-value mono">{{ getInputMessageCount(detail) }} messages</span>
                </div>
              }
              @if (getStateMessageCount(detail)) {
                <div class="detail-section">
                  <span class="detail-label">Context:</span>
                  <span class="detail-value mono">{{ getStateMessageCount(detail) }} messages in state</span>
                </div>
              }
              @if (getRequestId(detail)) {
                <div class="detail-section">
                  <span class="detail-label">Request:</span>
                  <app-id
                    [value]="getRequestId(detail)!"
                    [link]="true"
                    hint="Click to view full request"
                    (opened)="onRequestIdClick($event)"
                  />
                </div>
              }
              @if (detail.llm.response_content_preview) {
                <div class="detail-section">
                  <span class="detail-label">Response:</span>
                  <span class="detail-value response-preview">{{ detail.llm.response_content_preview }}</span>
                </div>
              } @else if (isPending(detail)) {
                <div class="detail-section">
                  <span class="detail-label">Response:</span>
                  <span class="detail-value pending">Waiting for LLM response...</span>
                </div>
              }
              @if (detail.llm.tool_calls && detail.llm.tool_calls.length > 0) {
                <div class="detail-section">
                  <span class="detail-label">Tool Calls:</span>
                  <div class="tool-calls">
                    @for (tc of detail.llm.tool_calls; track tc.name) {
                      <span class="tool-chip" [style.background]="getToolColor(tc.name)">{{ tc.name }}</span>
                    }
                  </div>
                </div>
              }
              @if (getLLMMetrics(detail)) {
                <div class="detail-section">
                  <span class="detail-label">Output:</span>
                  <span class="detail-value mono">{{ getOutputChars(detail) }} chars</span>
                </div>
              }
            }

            <!-- Tool Details (combined call + result) -->
            @if (detail.step_type === 'tool' && detail.tool) {
              <div class="detail-section">
                <span class="detail-label">Tool:</span>
                <span class="detail-value mono">{{ detail.tool.name }}</span>
              </div>
              @if (detail.tool.arguments) {
                <div class="detail-section">
                  <span class="detail-label">Arguments:</span>
                  <pre class="detail-json">{{ formatJson(detail.tool.arguments) }}</pre>
                </div>
              } @else if (!isDetailLoaded(entry)) {
                <div class="detail-section">
                  <span class="detail-label">Arguments:</span>
                  <span class="detail-value pending">Loading details...</span>
                </div>
              }
              @if (detail.tool.success !== undefined && detail.tool.success !== null) {
                <div class="detail-section">
                  <span class="detail-label">Status:</span>
                  <span class="detail-value" [class.success]="detail.tool.success" [class.failure]="!detail.tool.success">
                    {{ detail.tool.success ? 'Success' : 'Failed' }}
                  </span>
                </div>
              } @else if (isPending(detail)) {
                <div class="detail-section">
                  <span class="detail-label">Status:</span>
                  <span class="detail-value pending">Executing...</span>
                </div>
              }
              @if (detail.tool.result_preview) {
                <div class="detail-section">
                  <span class="detail-label">Result:</span>
                  <span class="detail-value result-preview">{{ detail.tool.result_preview }}</span>
                </div>
              }
              @if (detail.tool.error) {
                <div class="detail-section">
                  <span class="detail-label">Error:</span>
                  <span class="detail-value error">{{ detail.tool.error }}</span>
                </div>
              }
            }

            <!-- Check/Routing Details, and the data of the other bookkeeping steps -->
            @if (showsStepData(detail)) {
              @if (getRoutingData(detail); as data) {
                <div class="detail-section">
                  <span class="detail-label">{{ stepDataLabel(detail) }}:</span>
                  <pre class="detail-json">{{ formatJson(data) }}</pre>
                </div>
              }
            }

            <!-- Error Details -->
            @if (detail.step_type === 'error' && detail.error) {
              <div class="detail-section">
                <span class="detail-label">Type:</span>
                <span class="detail-value mono">{{ detail.error.type }}</span>
              </div>
              <div class="detail-section">
                <span class="detail-label">Message:</span>
                <span class="detail-value error">{{ detail.error.message }}</span>
              </div>
              @if (detail.error.traceback) {
                <div class="detail-section">
                  <span class="detail-label">Traceback:</span>
                  <pre class="detail-json error">{{ detail.error.traceback }}</pre>
                </div>
              } @else if (!isDetailLoaded(entry)) {
                <div class="detail-section">
                  <span class="detail-label">Traceback:</span>
                  <span class="detail-value pending">Loading details...</span>
                </div>
              }
            }

            <!-- Phase Info (not for a job without phases) -->
            @if (showPhase() && phaseLabel(detail); as phase) {
              <div class="detail-section" [class.memory-detail]="!!memory">
                <span class="detail-label">Phase:</span>
                <span class="detail-value">{{ phase }}</span>
              </div>
            }

            <!-- Iteration (a memory row of the background observer has none) -->
            @if (!memory || detail.iteration) {
              <div class="detail-section" [class.memory-detail]="!!memory">
                <span class="detail-label">Iteration:</span>
                <span class="detail-value mono">{{ detail.iteration }}</span>
              </div>
            }
          </div>
        }
      </div>
    </ng-template>
  `,
  styles: [
    `
      :host {
        display: block;
        height: 100%;
        overflow: hidden;
      }

      .activity-container {
        display: flex;
        flex-direction: column;
        height: 100%;
        background: var(--panel-bg);
        position: relative;
      }

      /* Filter Bar */
      /* The chips wrap in a narrow panel; the count and the refresh button
         stay at the end of the last line. */
      .filter-bar {
        display: flex;
        flex-wrap: wrap;
        gap: 4px;
        padding: 8px;
        background: var(--panel-header-bg);
        border-bottom: 1px solid var(--border-color);
        flex-shrink: 0;
        align-items: center;
      }

      .filter-btn {
        padding: 5px 12px;
        border: 1px solid var(--border-color);
        border-radius: var(--radius-control);
        background: transparent;
        color: var(--text-secondary);
        font-size: 11px;
        font-family: inherit;
        cursor: pointer;
        transition: all 0.15s ease;
      }

      .filter-btn:hover {
        background: var(--surface-0);
        color: var(--text-primary);
      }

      .filter-btn.active {
        background: var(--accent-color);
        color: var(--on-accent, var(--timeline-bg));
        border-color: var(--accent-color);
      }

      /* A row type's chip. Shown: a raised chip with the colour of that
         type's badge. Hidden: an outline, the name struck through and the
         dot hollow, so the state does not rest on colour alone. Only "All"
         takes the accent fill: seven filled chips in a row would shout. */
      .kind-chip,
      .kind-chip.active {
        display: inline-flex;
        align-items: center;
        gap: 6px;
        padding: 5px 10px;
        background: var(--surface-0);
        color: var(--text-primary);
        border-color: var(--border-color);
        white-space: nowrap;
      }

      .kind-chip:hover {
        border-color: var(--text-secondary);
      }

      .kind-chip:not(.active) {
        background: transparent;
        color: var(--text-secondary);
        text-decoration: line-through;
      }

      .kind-swatch {
        box-sizing: border-box;
        width: 8px;
        height: 8px;
        border-radius: 50%;
        flex-shrink: 0;
      }

      .kind-chip:not(.active) .kind-swatch {
        background: transparent !important;
        border: 1px solid var(--text-secondary);
      }

      .filter-btn:focus-visible,
      .sort-btn:focus-visible {
        outline: 2px solid var(--accent-color);
        outline-offset: 1px;
      }

      .sort-btn {
        padding: 5px 10px;
        border: 1px solid var(--border-color);
        border-radius: var(--radius-control);
        background: transparent;
        color: var(--text-secondary);
        font-size: 11px;
        font-family: inherit;
        cursor: pointer;
        transition: all 0.15s ease;
        white-space: nowrap;
      }

      .sort-btn:hover {
        background: var(--surface-0);
        color: var(--text-primary);
      }

      .entry-count {
        margin-left: auto;
        font-size: 11px;
        font-family: 'JetBrains Mono', monospace;
        color: var(--text-secondary);
      }

      /* The pill sits just under the filter bar or just above the bottom. */
      app-new-rows-pill {
        --new-rows-pill-top: 52px;
        --new-rows-pill-bottom: 12px;
      }

      /* Loading Overlay */
      .loading-overlay {
        position: absolute;
        top: 80px;
        left: 0;
        right: 0;
        bottom: 0;
        background: color-mix(in srgb, var(--panel-bg) 80%, transparent);
        display: flex;
        flex-direction: column;
        align-items: center;
        justify-content: center;
        gap: 12px;
        z-index: 10;
      }

      /* Error State */
      .error-state {
        display: flex;
        flex-direction: column;
        align-items: center;
        justify-content: center;
        gap: 12px;
        padding: 40px;
        color: color-mix(in srgb, var(--danger) 60%, var(--text-primary));
        flex: 1;
      }

      /* The message is often a request URL, which has no place to break:
         it wraps anywhere instead of running out of a narrow panel. */
      .error-state span {
        max-width: 100%;
        overflow-wrap: anywhere;
        text-align: center;
      }

      .error-state button {
        padding: 8px 16px;
        border: 1px solid var(--danger);
        border-radius: var(--radius-control);
        background: transparent;
        color: color-mix(in srgb, var(--danger) 60%, var(--text-primary));
        cursor: pointer;
      }

      .error-state button:hover {
        background: color-mix(in srgb, var(--danger) 10%, transparent);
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
        font-family: 'JetBrains Mono', monospace;
        margin-top: 8px;
      }

      /* Entry List */
      .entry-list {
        flex: 1;
        overflow: auto;
        padding: 8px;
      }

      .entry-item {
        border-left: 3px solid var(--border-color);
        margin-bottom: 4px;
        border-radius: var(--radius-surface);
        background: var(--surface-0);
        transition: all 0.15s ease;
      }

      .entry-item:hover {
        background: var(--panel-header-bg);
      }

      /* Phase-based background tinting */
      .entry-item.phase-strategic {
        background: color-mix(in srgb, var(--accent-color) 6%, transparent);
      }

      .entry-item.phase-strategic:hover {
        background: color-mix(in srgb, var(--accent-color) 10%, transparent);
      }

      .entry-item.phase-tactical {
        background: color-mix(in srgb, var(--success) 6%, transparent);
      }

      .entry-item.phase-tactical:hover {
        background: color-mix(in srgb, var(--success) 10%, transparent);
      }

      .entry-header {
        display: flex;
        align-items: center;
        gap: 8px;
        padding: 8px 10px;
        cursor: pointer;
        user-select: none;
      }

      /* A folded run of memory rows: one row with their count. Opened, its
         rows sit inside it, set in from the group's edge. */
      .entry-group {
        border-left: 3px solid var(--border-color);
        margin-bottom: 4px;
        border-radius: var(--radius-surface);
        background: var(--surface-0);
      }

      .group-header:hover {
        background: var(--panel-header-bg);
        border-radius: var(--radius-surface);
      }

      .group-header:focus-visible {
        outline: 2px solid var(--accent-color);
        outline-offset: -2px;
      }

      .group-steps {
        font-family: 'JetBrains Mono', monospace;
        font-size: 11px;
        color: var(--text-secondary);
        min-width: 36px;
        white-space: nowrap;
      }

      .group-rows {
        padding: 0 4px 4px 12px;
      }

      .group-rows .entry-item {
        background: var(--panel-bg);
      }

      .group-rows .entry-item:last-child {
        margin-bottom: 0;
      }

      /* What a memory row or a group says, in one line; the layout shortens
         it and the hover text has it whole. */
      .row-summary {
        flex: 1;
        min-width: 0;
        overflow: hidden;
        white-space: nowrap;
        text-overflow: ellipsis;
        font-size: 12px;
        color: var(--text-primary);
      }

      .memory-op {
        font-weight: 600;
      }

      .failed-tag {
        flex-shrink: 0;
        padding: 1px 6px;
        border: 1px solid var(--danger);
        border-radius: var(--radius-tag);
        color: color-mix(in srgb, var(--danger) 60%, var(--text-primary));
        font-size: 10px;
        font-weight: 600;
        text-transform: uppercase;
        white-space: nowrap;
      }

      .step-number {
        font-family: 'JetBrains Mono', monospace;
        font-size: 11px;
        color: var(--text-muted);
        min-width: 36px;
      }

      .step-badge {
        padding: 2px 6px;
        border-radius: var(--radius-tag);
        font-size: 11px;
        font-weight: 600;
        /* The label on a solid ramp fill: white on Travertine's dark fills,
           dark on Senate's light ones (the ramp shares --info's lightness). */
        color: var(--on-info);
        text-transform: uppercase;
      }

      .node-name {
        font-size: 12px;
        color: var(--text-primary);
        flex: 1;
        min-width: 0;
        overflow: hidden;
        white-space: nowrap;
        text-overflow: ellipsis;
      }

      .latency {
        font-family: 'JetBrains Mono', monospace;
        font-size: 11px;
        color: var(--text-muted);
      }

      .timestamp {
        font-family: 'JetBrains Mono', monospace;
        font-size: 11px;
        color: var(--text-muted);
      }

      .expand-icon {
        font-size: 10px;
        color: var(--text-muted);
        width: 16px;
        text-align: center;
      }

      /* Entry Details: a theme surface; the boxes inside it are wells. */
      .entry-details {
        padding: 8px 10px 12px 52px;
        border-top: 1px solid var(--border-color);
        background: var(--surface-0);
      }

      .detail-section {
        display: flex;
        gap: 8px;
        margin-bottom: 6px;
        font-size: 12px;
      }

      .detail-section:last-child {
        margin-bottom: 0;
      }

      .detail-label {
        color: var(--text-secondary);
        min-width: 70px;
        flex-shrink: 0;
      }

      /* A memory row's labels are longer ("Already present:"). */
      .memory-detail .detail-label {
        min-width: 112px;
      }

      .detail-value {
        color: var(--text-primary);
        word-break: break-word;
      }

      .detail-value.mono {
        font-family: 'JetBrains Mono', monospace;
      }

      .detail-value.success {
        color: var(--success);
      }

      .detail-value.failure,
      .detail-value.error {
        color: color-mix(in srgb, var(--danger) 60%, var(--text-primary));
      }

      .detail-value.response-preview,
      .detail-value.result-preview {
        white-space: pre-wrap;
        word-break: break-word;
        max-height: 200px;
        overflow-y: auto;
        display: block;
        padding: 6px 8px;
        background: var(--surface-sunken);
        border: 1px solid var(--border-hairline);
        border-radius: var(--radius-tag);
        font-size: 11px;
        line-height: 1.4;
      }

      .detail-json {
        margin: 0;
        padding: 6px 8px;
        background: var(--surface-sunken);
        border: 1px solid var(--border-hairline);
        border-radius: var(--radius-tag);
        font-family: 'JetBrains Mono', monospace;
        font-size: 11px;
        color: var(--text-primary);
        overflow-x: auto;
        max-height: 150px;
        white-space: pre-wrap;
        word-break: break-all;
      }

      .tool-calls {
        display: flex;
        flex-wrap: wrap;
        gap: 4px;
      }

      .tool-chip {
        padding: 2px 8px;
        border-radius: var(--radius-tag);
        background: var(--accent-color);
        color: var(--on-info);
        font-size: 11px;
        font-family: 'JetBrains Mono', monospace;
      }

      /* Infinite-scroll footer */
      .load-more {
        display: flex;
        align-items: center;
        justify-content: center;
        gap: 8px;
        padding: 12px;
        font-size: 12px;
        color: var(--text-muted);
      }

      .load-more-btn {
        display: block;
        width: 100%;
        padding: 8px;
        margin-top: 4px;
        border: 1px solid var(--border-color);
        border-radius: var(--radius-control);
        background: transparent;
        color: var(--text-secondary);
        font-size: 11px;
        font-family: inherit;
        cursor: pointer;
        transition: all 0.15s ease;
      }

      .load-more-btn:hover {
        background: var(--surface-0);
        color: var(--text-primary);
      }

      .pending-indicator {
        font-size: 10px;
        color: color-mix(in srgb, var(--warning) 60%, var(--text-primary));
        font-style: italic;
        animation: pulse 1.5s ease-in-out infinite;
      }

      @keyframes pulse {
        0%, 100% { opacity: 1; }
        50% { opacity: 0.5; }
      }

      .detail-value.pending {
        color: color-mix(in srgb, var(--warning) 60%, var(--text-primary));
        font-style: italic;
      }
    `,
  ],
})
export class AgentActivityComponent {
  readonly trace = inject(AuditTraceService);
  /** The reader's sort order and filter, remembered per job (TraceViewService). */
  readonly view = inject(TraceViewService);
  private readonly data = inject(DataService);
  private readonly jobContext = inject(JobContextService);
  private readonly requestService = inject(RequestService);

  /**
   * False for a job without phases: its rows carry no phase tint and no
   * "Phase:" line, whatever label an older agent stored on them.
   */
  readonly showPhase = computed(() => this.jobContext.plansInPhases(this.data.currentJobId()));

  // Local expanded state (which rows are open) + which have had detail fetched.
  private readonly expandedIds = signal<Set<string>>(new Set());
  private readonly detailLoadedIds = signal<Set<string>>(new Set());

  readonly memoryColor = MEMORY_COLOR;

  /**
   * Runs of memory rows are folded unless memory rows are all the reader
   * asked for: then every row stands alone.
   */
  private readonly foldMemory = computed(() => {
    const hidden = this.view.hidden();
    return !(hidden.size === this.chips.length - 1 && !hidden.has('memory'));
  });

  /** What the list shows: the rows, with every run of memory rows as one group. */
  readonly items = computed<TraceItem[]>(() =>
    groupMemoryRuns(this.trace.rows(), this.foldMemory()),
  );

  /**
   * Rows of opened memory groups. A group is open while one of its rows is in
   * here, so it stays open when it grows, at either end, by rows that arrive
   * or are paged in.
   */
  private readonly openGroupRows = signal<Set<string>>(new Set());

  /** A row object is new when its content is: what it says is worked out once. */
  private readonly memoryViews = new WeakMap<AuditEntry, MemoryRowView | null>();
  private readonly groupViews = new WeakMap<AuditEntry[], MemoryGroupView>();

  constructor() {
    // Drive the trace off the selected job and the reader's view of it. The
    // view is derived from the job, so the two change in one turn and the
    // list is read once.
    effect(() => {
      const jobId = this.data.currentJobId();
      const order = this.view.order();
      const hidden = this.view.hidden();
      untracked(() => void this.trace.show({ jobId, order, hidden }));
    });
    // While this panel is on screen its trace follows a running job (AUTO)
    // and answers the picker's refresh.
    inject(DestroyRef).onDestroy(inject(LiveTailService).attach(this.trace));
  }

  /**
   * The filter chips, one per row type (core/services/audit-kinds.ts). Each
   * carries the colour of its rows' badge.
   */
  readonly chips: { kind: AuditRowKind; label: string; title: string; color: string }[] = [
    { kind: 'llm', label: 'LLM', title: 'Model calls', color: 'var(--cat-4)' },
    {
      kind: 'file',
      label: 'File',
      title: 'File tool calls (read_file, write_file, edit_file and the like)',
      color: 'var(--cat-6)',
    },
    {
      kind: 'tool',
      label: 'Tool',
      title: 'Tool calls other than file and citation tools',
      color: 'var(--cat-7)',
    },
    { kind: 'cite', label: 'Cite', title: 'Citation tool calls', color: 'var(--cat-3)' },
    {
      kind: 'memory',
      label: 'Memory',
      title: 'What memory and the knowledge base did around a model call',
      color: MEMORY_COLOR,
    },
    {
      kind: 'system',
      label: 'System',
      title: 'Start, phase changes, checks and receipts',
      color: 'var(--text-muted)',
    },
    {
      kind: 'error',
      label: 'Errors',
      title: 'Errors, warnings and tool calls that failed',
      color: 'var(--danger)',
    },
  ];

  /** A click hides or shows the type; with Shift or Alt it shows that type alone. */
  onChip(kind: AuditRowKind, event: MouseEvent): void {
    if (event.shiftKey || event.altKey) this.view.showOnly(kind);
    else this.view.toggleKind(kind);
  }

  /** Near the bottom → fetch the next page (infinite scroll). */
  onScroll(event: Event): void {
    const el = event.target as HTMLElement;
    if (el.scrollHeight - el.scrollTop - el.clientHeight < 240) {
      void this.trace.loadMore();
    }
  }

  // Step type color mapping (fallback for non-tool steps)
  private readonly stepColors: Record<AuditStepType, string> = {
    initialize: 'var(--cat-6)',      // lapis  (was blue)
    llm: 'var(--cat-4)',             // olive  (was green)
    tool: 'var(--cat-7)',            // violet (was purple)
    check: 'var(--cat-2)',           // copper (was peach)
    routing: 'var(--cat-5)',         // slate-teal (was teal)
    phase_complete: 'var(--cat-3)',  // gold   (was sapphire)
    error: 'var(--danger)',          // semantic
  };

  // Tool category color mapping (Imperial ramp)
  private readonly toolCategoryColors: Record<string, string> = {
    workspace: 'var(--cat-6)',      // lapis  (was blue)
    core: 'var(--cat-7)',           // violet (was purple)
    research: 'var(--cat-5)',       // slate-teal (was teal)
    citation: 'var(--cat-3)',       // gold   (was yellow)
    graph: 'var(--cat-8)',          // mauve  (was pink)
    communication: 'var(--cat-4)',  // olive  (was green)
    delegation: 'var(--cat-2)',     // copper (was peach)
  };

  // Tool name -> category: shared with the filter (core/services/audit-kinds.ts).
  private readonly toolCategories = TOOL_CATEGORIES;

  // Step type badge labels
  private readonly stepBadges: Record<AuditStepType, string> = {
    initialize: 'INIT',
    llm: 'LLM',
    tool: 'TOOL',
    check: 'CHECK',
    routing: 'ROUTE',
    phase_complete: 'PHASE',
    error: 'ERROR',
  };

  toggleExpanded(entry: AuditEntry): void {
    const entryId = entry._id;
    const current = this.expandedIds();
    const updated = new Set(current);

    if (updated.has(entryId)) {
      updated.delete(entryId);
    } else {
      updated.add(entryId);
      // Lazy-load the heavy detail (arguments / traceback / state) on first
      // open. A memory row has none: the list row carries all it has to say.
      if (!this.memoryView(entry)) {
        void this.trace.loadDetail(entry).then(() => {
          this.detailLoadedIds.update((s) => new Set(s).add(entryId));
        });
      }
    }

    this.expandedIds.set(updated);
  }

  /** What a memory row says, or null for any other row. */
  memoryView(entry: AuditEntry): MemoryRowView | null {
    let view = this.memoryViews.get(entry);
    if (view === undefined) {
      view = describeMemoryRow(entry);
      this.memoryViews.set(entry, view);
    }
    return view;
  }

  /** What a folded run of memory rows says in its one line. */
  groupView(rows: AuditEntry[]): MemoryGroupView {
    let view = this.groupViews.get(rows);
    if (!view) {
      view = describeMemoryGroup(rows);
      this.groupViews.set(rows, view);
    }
    return view;
  }

  isGroupOpen(rows: AuditEntry[]): boolean {
    const open = this.openGroupRows();
    return open.size > 0 && rows.some((row) => open.has(row._id));
  }

  toggleGroup(rows: AuditEntry[]): void {
    const open = new Set(this.openGroupRows());
    if (rows.some((row) => open.has(row._id))) {
      for (const row of rows) open.delete(row._id);
    } else {
      open.add(rows[0]._id);
    }
    this.openGroupRows.set(open);
  }

  /** What a row is called in its line: a tool call by its tool, any other row by its node. */
  rowName(entry: AuditEntry): string {
    return (entry.step_type === 'tool' && entry.tool?.name) || entry.node_name;
  }

  /** A tool call whose result says it failed, or a memory step that reports a failure. */
  hasFailed(entry: AuditEntry, memory: MemoryRowView | null): boolean {
    return entry.tool?.success === false || memory?.failed === true;
  }

  /**
   * "strategic (0)". Null for a row without a phase, and for a
   * `phase_complete` row: its payload carries a `phase` object (what was
   * archived) that the audit read merges over the row's phase, and printing
   * it gave "Phase: [object Object]". The object is listed with the row's
   * data instead.
   */
  phaseLabel(entry: AuditEntry): string | null {
    if (typeof entry.phase !== 'string' || entry.phase === '') return null;
    return entry.phase_number !== undefined ? `${entry.phase} (${entry.phase_number})` : entry.phase;
  }

  /** The steps that keep the job's books carry their data in the row: show it. */
  showsStepData(entry: AuditEntry): boolean {
    const stepType = String(entry.step_type);
    return !['initialize', 'llm', 'tool', 'error', 'warning'].includes(stepType) && !isMemoryStep(stepType);
  }

  stepDataLabel(entry: AuditEntry): string {
    return entry.step_type === 'check' || entry.step_type === 'routing' ? 'Decision' : 'Data';
  }

  isExpanded(entryId: string): boolean {
    return this.expandedIds().has(entryId);
  }

  isDetailLoaded(entry: AuditEntry): boolean {
    return this.detailLoadedIds().has(entry._id);
  }

  getStepColor(stepType: AuditStepType, entry?: AuditEntry): string {
    // For tool steps, use category-based coloring
    if (stepType === 'tool' && entry?.tool?.name) {
      const category = this.toolCategories[entry.tool.name];
      if (category && this.toolCategoryColors[category]) {
        return this.toolCategoryColors[category];
      }
    }
    if (isMemoryStep(String(stepType))) return MEMORY_COLOR;
    return this.stepColors[stepType] || 'var(--text-muted)';
  }

  getToolCategory(toolName: string): string | undefined {
    return this.toolCategories[toolName];
  }

  getToolColor(toolName: string): string {
    const category = this.toolCategories[toolName];
    if (category && this.toolCategoryColors[category]) {
      return this.toolCategoryColors[category];
    }
    return this.stepColors.tool; // Default purple for unknown tools
  }

  getStepBadge(stepType: AuditStepType, entry?: AuditEntry): string {
    // For tool steps, show the category as the badge
    if (stepType === 'tool' && entry?.tool?.name) {
      const category = this.toolCategories[entry.tool.name];
      if (category) {
        // Abbreviate category names for badge display
        const categoryBadges: Record<string, string> = {
          workspace: 'FILE',
          core: 'CORE',
          document: 'DOC',
          research: 'WEB',
          citation: 'CITE',
          graph: 'GRAPH',
        };
        return categoryBadges[category] || 'TOOL';
      }
    }
    if (isMemoryStep(String(stepType))) {
      return stepType === 'knowledge_inject' || stepType === 'kb_unavailable' ? 'KNOWLEDGE' : 'MEMORY';
    }
    return this.stepBadges[stepType] || stepType.replace(/_/g, ' ').toUpperCase();
  }

  formatLatency(ms: number): string {
    if (ms < 1000) {
      return `${ms}ms`;
    }
    return `${(ms / 1000).toFixed(1)}s`;
  }

  formatTime(timestamp: string): string {
    const date = new Date(timestamp);
    return date.toLocaleTimeString(undefined, {
      hour: '2-digit',
      minute: '2-digit',
      second: '2-digit',
      hour12: false,
    });
  }

  formatJson(obj: Record<string, unknown> | unknown): string {
    try {
      return JSON.stringify(obj, null, 2);
    } catch {
      return '[object]';
    }
  }

  // Helper methods for accessing nested data that may not be typed
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  private asAny(obj: unknown): any {
    return obj;
  }

  hasWorkspace(entry: AuditEntry): boolean {
    return !!this.asAny(entry)['workspace'];
  }

  getWorkspaceCreated(entry: AuditEntry): boolean {
    return this.asAny(entry)['workspace']?.['created'] === true;
  }

  hasPhaseAlternation(entry: AuditEntry): boolean {
    return this.asAny(entry)['phase_alternation'] === true;
  }

  getStrategicTodosCount(entry: AuditEntry): number | undefined {
    return this.asAny(entry)['strategic_todos'];
  }

  getInstructionsLength(entry: AuditEntry): number | undefined {
    return this.asAny(entry)['instructions_length'];
  }

  getInputMessageCount(entry: AuditEntry): number | undefined {
    return this.asAny(entry.llm)?.['input_message_count'];
  }

  getStateMessageCount(entry: AuditEntry): number | undefined {
    return this.asAny(entry)['state']?.['message_count'];
  }

  getLLMMetrics(entry: AuditEntry): Record<string, unknown> | undefined {
    return this.asAny(entry.llm)?.['metrics'];
  }

  getOutputChars(entry: AuditEntry): number {
    return this.asAny(entry.llm)?.['metrics']?.['output_chars'] || 0;
  }

  getRoutingData(entry: AuditEntry): Record<string, unknown> | undefined {
    // Routing entries may have various fields - return any non-standard fields
    const known = new Set([
      '_id', 'id', 'job_id', 'step_number', 'step_type', 'node_name', 'timestamp',
      'latency_ms', 'iteration', 'phase', 'phase_number', 'metadata', 'agent_type',
      'llm', 'tool', 'error', 'state', 'started_at', 'completed_at',
    ]);
    const extra: Record<string, unknown> = {};
    for (const [key, value] of Object.entries(entry)) {
      if (!known.has(key) && value !== undefined) {
        extra[key] = value;
      }
    }
    // `phase_complete`: the payload's `phase` object replaced the row's phase.
    if (entry.phase !== null && typeof entry.phase === 'object') {
      extra['phase'] = entry.phase;
    }
    return Object.keys(extra).length > 0 ? extra : undefined;
  }

  getRequestId(entry: AuditEntry): string | undefined {
    return this.asAny(entry.llm)?.['request_id'];
  }

  onRequestIdClick(requestId: string): void {
    this.requestService.loadRequest(requestId);
  }

  /**
   * A step that waits for its result (`completed_at` is null). Only steps
   * written in two parts carry `started_at`; the live tail reads an open step
   * again until its result is there.
   */
  isPending(entry: AuditEntry): boolean {
    return isOpenAuditEntry(entry);
  }
}
