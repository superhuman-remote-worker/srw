import { Component, DestroyRef, effect, inject, signal, untracked } from '@angular/core';
import { takeUntilDestroyed } from '@angular/core/rxjs-interop';
import { ActivatedRoute, Router } from '@angular/router';
import { TimelineComponent } from '../components/timeline/timeline.component';
import { SplitPanelComponent } from '../layout/split-panel/split-panel.component';
import { LayoutPickerComponent } from '../components/layout-picker/layout-picker.component';
import { SidebarToggleComponent } from '../../shell/sidebar-toggle/sidebar-toggle.component';
import { AppIconButtonComponent } from '../../ui/icon-button';
import { AppIconComponent } from '../../ui/icon';
import { LayoutService } from '../services/layout.service';
import { DataService } from '../../core/services/data.service';
import { JOB_PARAM, rememberJob } from '../workbench-job';

/** The layout picker's own width (layout-picker.component.ts). */
const PICKER_WIDTH = 320;

@Component({
  selector: 'app-workbench-page',
  standalone: true,
  imports: [
    TimelineComponent,
    SplitPanelComponent,
    LayoutPickerComponent,
    SidebarToggleComponent,
    AppIconButtonComponent,
    AppIconComponent,
  ],
  template: `
    <div class="workbench-frame">
      <header class="workbench-header">
        <app-sidebar-toggle />
        <app-timeline />
        <!-- The layout controls live with the panels they arrange, not in
             the rail (navigation_fixed_rail.md F6). -->
        <div class="workbench-actions">
          <app-icon-button
            ariaLabel="Choose layout"
            tooltip="Choose layout"
            (clicked)="toggleLayoutPicker($event)"
          >
            <app-icon size="md">dashboard_customize</app-icon>
          </app-icon-button>
          <app-icon-button
            ariaLabel="Reset layout"
            tooltip="Reset layout"
            (clicked)="layoutService.resetLayout()"
          >
            <app-icon size="md">restart_alt</app-icon>
          </app-icon-button>
        </div>
      </header>
      @if (pickerOpen()) {
        <app-layout-picker [top]="pickerTop()" [left]="pickerLeft()" (closed)="pickerOpen.set(false)" />
      }
      <main class="workbench-main">
        <app-split-panel [config]="layoutService.layout()" />
      </main>
    </div>
  `,
  styles: [
    `
      :host {
        display: block;
        height: 100%;
      }

      .workbench-frame {
        display: flex;
        flex-direction: column;
        height: 100%;
        overflow: hidden;
      }

      /* The bar's surface belongs to the header, not the timeline inside it,
         so the sidebar toggle and the layout controls sit on it too.

         The left inset and the gap are the other pages' header bar (12px, 8px
         on a phone). They are on the header and not on the toggle: the
         toggle's host is display: contents, where a padding does nothing, and
         its button used to sit against the window's edge. */
      .workbench-header {
        display: flex;
        align-items: center;
        gap: 12px;
        flex-shrink: 0;
        padding-left: 12px;
        background: var(--timeline-bg);
        border-bottom: 1px solid var(--border-color);
      }

      .workbench-header app-timeline {
        flex: 1;
        min-width: 0;
      }

      .workbench-actions {
        display: flex;
        align-items: center;
        gap: 4px;
        padding-right: 16px;
        flex-shrink: 0;
      }

      @media (max-width: 768px) {
        .workbench-header {
          gap: 8px;
          padding-left: 8px;
        }

        .workbench-actions {
          padding-right: 8px;
        }
      }

      .workbench-main {
        flex: 1;
        overflow: hidden;
      }
    `,
  ],
})
/**
 * The workbench page: the top bar and the panels.
 *
 * It keeps the selected job in the URL, `/workbench?job=<id>`, so a reload,
 * the browser's back and forward buttons and a pasted link all show the job
 * they name. The selection itself is `DataService.currentJobId`, which every
 * panel reads; this page copies it both ways while it is on screen:
 *
 * - The URL says which job is selected, or that none is. A page opened
 *   without a job in its URL was sent to one by `workbenchJobGuard` if there
 *   was one to show (the selected job, else the one shown last).
 * - The selection changes here (the picker, a Jobs panel): the URL follows
 *   with a new history entry, so Back returns to the job before.
 * - The picker's × clears the selection, the URL and the remembered job.
 */
export class WorkbenchPageComponent {
  readonly layoutService = inject(LayoutService);
  private readonly data = inject(DataService);
  private readonly route = inject(ActivatedRoute);
  private readonly router = inject(Router);

  /**
   * The job the URL names, or will name once the navigation this page
   * started has ended. Null: none.
   */
  private urlJob: string | null = null;

  /** This page's own path, to tell a navigation that leaves it from one that stays. */
  private readonly ownPath = this.route.snapshot.pathFromRoot
    .flatMap((part) => part.url.map((segment) => segment.path))
    .join('/');

  constructor() {
    // A link, a reload, Back or Forward: the URL says which job, or none.
    this.route.queryParamMap.pipe(takeUntilDestroyed(inject(DestroyRef))).subscribe((params) => {
      this.urlJob = params.get(JOB_PARAM) || null;
      this.data.setCurrentJob(this.urlJob);
    });

    effect(() => {
      const job = this.data.currentJobId();
      untracked(() => this.onSelection(job));
    });
  }

  /** The selection changed, or was read for the first time. */
  private onSelection(job: string | null): void {
    // On the way to another page the selection is that page's business: the
    // review queue clears it before it opens, and this page must neither
    // forget its job for that nor pull the reader back with a URL of its own.
    if (this.leaving()) return;
    rememberJob(job);
    if (job === this.urlJob) return;
    this.urlJob = job;
    void this.router.navigate([], {
      relativeTo: this.route,
      queryParams: { [JOB_PARAM]: job },
      queryParamsHandling: 'merge',
    });
  }

  /** A navigation to another page is under way. */
  private leaving(): boolean {
    const target = this.router.currentNavigation()?.extractedUrl;
    if (!target) return false;
    const path =
      target.root.children['primary']?.segments.map((segment) => segment.path).join('/') ?? '';
    return path !== this.ownPath;
  }

  readonly pickerOpen = signal(false);
  readonly pickerTop = signal(0);
  readonly pickerLeft = signal(0);

  /** Opens the picker right-aligned under its button. The click must not
   *  reach the document, where the picker's own outside-click handler would
   *  close it again straight away. */
  toggleLayoutPicker(event: MouseEvent): void {
    event.stopPropagation();
    if (!this.pickerOpen()) {
      const rect = ((event.currentTarget ?? event.target) as HTMLElement).getBoundingClientRect();
      this.pickerTop.set(rect.bottom + 6);
      this.pickerLeft.set(Math.max(8, rect.right - PICKER_WIDTH));
    }
    this.pickerOpen.update((open) => !open);
  }
}
