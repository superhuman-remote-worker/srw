import { Component, inject, OnInit, OnDestroy } from '@angular/core';
import { DataService } from '../../../core/services/data.service';
import { JobContextService } from '../../../core/services/job-context.service';
import { LiveTailService } from '../../../core/services/live-tail.service';
import { JobPickerComponent } from '../job-picker/job-picker.component';

/**
 * The workbench's top bar: the job picker, its refresh button and the AUTO
 * switch. Fixed 60px height.
 *
 * The picker shows and sets the one selection every panel reads
 * (`DataService.currentJobId`); the workbench page keeps it in the URL.
 *
 * AUTO (off by default) refreshes the job list every 15 s and lets the open
 * panels follow a running job (LiveTailService). The refresh button reloads
 * the list and brings every open panel up to date, whatever AUTO says.
 */
@Component({
  selector: 'app-timeline',
  imports: [JobPickerComponent],
  template: `
    <div class="timeline">
      <app-job-picker
        class="job-picker"
        [jobs]="jobContext.listedJobs()"
        [selectedId]="data.currentJobId()"
        [selectedJob]="jobContext.activeJob()"
        [unknown]="jobContext.activeJobUnknown()"
        (picked)="data.setCurrentJob($event)"
        (cleared)="data.setCurrentJob(null)"
      />
      <button
        class="refresh-btn"
        (click)="onRefresh()"
        [disabled]="data.isLoading()"
        title="Refresh the job list and the open panels"
      >
        &#x21bb;
      </button>
      <button
        class="auto-refresh-btn"
        [class.active]="data.autoRefreshEnabled()"
        (click)="toggleAutoRefresh()"
        [title]="data.autoRefreshEnabled()
          ? 'The panels follow a running job and the job list refreshes every 15 s. Click to stop.'
          : 'Off: the panels and the job list stay as loaded. Click to follow a running job.'"
      >
        @if (data.autoRefreshEnabled()) {
          <span class="auto-indicator"></span>
        }
        AUTO
      </button>

    </div>
  `,
  styles: [
    `
      /* Surface and bottom border come from the workbench header this bar
         sits in, which also carries the sidebar toggle and layout controls. */
      .timeline {
        display: flex;
        align-items: center;
        gap: 16px;
        height: 60px;
        /* The header this bar sits in owns the left inset and the gaps. */
        padding: 0 8px 0 0;
      }

      .play-button {
        display: flex;
        align-items: center;
        justify-content: center;
        width: 36px;
        height: 36px;
        border: none;
        border-radius: 50%;
        background: var(--accent-color);
        color: var(--timeline-bg);
        cursor: pointer;
        transition: transform 0.1s, background 0.2s;
      }

      .play-button:hover {
        background: var(--accent-hover);
        transform: scale(1.05);
      }

      .play-button:active {
        transform: scale(0.95);
      }

      .play-button:disabled {
        opacity: 0.4;
        cursor: not-allowed;
        transform: none;
      }

      .play-button:disabled:hover {
        background: var(--accent-color);
        transform: none;
      }

      .play-button svg {
        width: 16px;
        height: 16px;
      }

      .time-display {
        font-family: 'JetBrains Mono', monospace;
        font-size: 13px;
        color: var(--text-secondary);
        min-width: 70px;
      }

      .scrubber-container {
        flex: 1;
        position: relative;
        height: 20px;
        display: flex;
        align-items: center;
      }

      .scrubber {
        width: 100%;
        height: 6px;
        -webkit-appearance: none;
        appearance: none;
        background: var(--track-bg);
        border-radius: var(--radius-pill);
        cursor: pointer;
        margin: 0;
      }

      .scrubber::-webkit-slider-thumb {
        -webkit-appearance: none;
        appearance: none;
        width: 14px;
        height: 14px;
        background: var(--accent-color);
        border-radius: 50%;
        cursor: pointer;
        border: 2px solid var(--timeline-bg);
        box-shadow: 0 1px 3px rgba(0, 0, 0, 0.3);
      }

      .scrubber::-moz-range-thumb {
        width: 14px;
        height: 14px;
        background: var(--accent-color);
        border-radius: 50%;
        cursor: pointer;
        border: 2px solid var(--timeline-bg);
        box-shadow: 0 1px 3px rgba(0, 0, 0, 0.3);
      }

      .scrubber:hover::-webkit-slider-thumb {
        background: var(--accent-hover);
        transform: scale(1.1);
      }

      .scrubber:hover::-moz-range-thumb {
        background: var(--accent-hover);
        transform: scale(1.1);
      }

      .scrubber:disabled {
        opacity: 0.4;
        cursor: not-allowed;
      }

      .scrubber:disabled::-webkit-slider-thumb {
        cursor: not-allowed;
      }

      .scrubber:disabled::-moz-range-thumb {
        cursor: not-allowed;
      }

      .scrubber-container.disabled {
        opacity: 0.4;
        pointer-events: none;
      }

      .divider {
        width: 1px;
        height: 24px;
        background: var(--border-color);
      }

      /* The picker takes the room the bar has, up to a width a name fits in,
         and gives it back first when the bar is narrow. */
      .job-picker {
        flex: 0 1 560px;
        min-width: 96px;
      }

      .refresh-btn {
        padding: 6px 10px;
        border: none;
        border-radius: var(--radius-control);
        background: transparent;
        color: var(--text-secondary);
        font-size: 14px;
        cursor: pointer;
        transition: all 0.15s ease;
      }

      .refresh-btn:hover:not(:disabled) {
        background: var(--surface-0);
        color: var(--text-primary);
      }

      .refresh-btn:disabled {
        opacity: 0.5;
        cursor: not-allowed;
      }

      .auto-refresh-btn {
        display: flex;
        align-items: center;
        gap: 4px;
        padding: 4px 8px;
        border: 1px solid var(--border-color);
        border-radius: var(--radius-control);
        background: transparent;
        color: var(--text-secondary);
        font-size: 10px;
        font-family: 'JetBrains Mono', monospace;
        font-weight: 500;
        cursor: pointer;
        transition: all 0.15s ease;
      }

      .auto-refresh-btn:hover {
        background: var(--surface-0);
        color: var(--text-primary);
      }

      .auto-refresh-btn.active {
        background: var(--accent-color);
        color: var(--timeline-bg);
        border-color: var(--accent-color);
      }

      .auto-refresh-btn.active:hover {
        background: var(--accent-hover);
        border-color: var(--accent-hover);
      }

      .auto-indicator {
        width: 6px;
        height: 6px;
        background: currentColor;
        border-radius: 50%;
        animation: pulse 1.5s ease-in-out infinite;
      }

      @keyframes pulse {
        0%, 100% { opacity: 1; }
        50% { opacity: 0.4; }
      }

      .loading-indicator {
        display: flex;
        align-items: center;
        gap: 6px;
        font-size: 11px;
        color: var(--text-muted);
      }

      .progress-text {
        font-family: 'JetBrains Mono', monospace;
      }

      .cache-indicator {
        font-size: 14px;
        color: var(--success);
        cursor: help;
      }
    `,
  ],
})
export class TimelineComponent implements OnInit, OnDestroy {
  readonly data = inject(DataService);
  readonly jobContext = inject(JobContextService);
  private readonly liveTail = inject(LiveTailService);
  private unwatchJobList: (() => void) | null = null;

  ngOnInit(): void {
    this.jobContext.loadJobs();
    // The job list refreshes while the workbench is on screen and AUTO is on.
    this.unwatchJobList = this.liveTail.watchJobList();
  }

  ngOnDestroy(): void {
    this.unwatchJobList?.();
  }

  /** The job list and every open panel, whatever AUTO says. */
  onRefresh(): void {
    void this.jobContext.refreshJobs();
    this.data.refresh();
  }

  toggleAutoRefresh(): void {
    this.data.toggleAutoRefresh();
  }
}
