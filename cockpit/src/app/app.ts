import {Component, DestroyRef, computed, effect, inject, OnInit, signal} from '@angular/core';
import {DOCUMENT} from '@angular/common';
import {takeUntilDestroyed} from '@angular/core/rxjs-interop';
import {TranslocoPipe} from '@jsverse/transloco';
import {ActivatedRoute, NavigationEnd, Router, RouterOutlet} from '@angular/router';
import {filter} from 'rxjs';
import {SidebarComponent} from './shell/sidebar/sidebar.component';
import {SearchDialogComponent} from './shell/search/search-dialog.component';
import {SidebarResizerComponent} from './shell/sidebar-resizer/sidebar-resizer.component';
import {AppToastContainerComponent} from './ui/toast';
import {ComponentRegistryService} from './core/services/component-registry.service';
import {ViewportService} from './core/services/viewport.service';
import {UserService} from './core/services/user.service';
import {SidebarService} from './core/services/sidebar.service';
import {ActionCenterService} from './core/services/action-center.service';
import {EmptyCatalogBannerComponent} from './shell/empty-catalog-banner/empty-catalog-banner.component';
import {ReadinessGateBannerComponent} from './shell/readiness-gate-banner/readiness-gate-banner.component';
import {ViewModeBannerComponent} from './shell/view-mode-banner/view-mode-banner.component';
import {LiveTalkBarComponent} from './shell/live-talk-bar/live-talk-bar.component';
import {AppPwaBannerComponent} from './shell/pwa-banner/pwa-banner.component';
import {AppIconComponent} from './ui/icon';

@Component({
  selector: 'app-root',
  imports: [
    RouterOutlet,
    SidebarComponent,
    SidebarResizerComponent,
    SearchDialogComponent,
    AppToastContainerComponent,
    EmptyCatalogBannerComponent,
    ReadinessGateBannerComponent,
    ViewModeBannerComponent,
    LiveTalkBarComponent,
    AppPwaBannerComponent,
    AppIconComponent,
    TranslocoPipe,
  ],
  template: `
    @if (!canvasPopoutRoute()) {
      <app-pwa-banner />
    }
    <div class="app-container">
      @if (showSidebar()) {
        <app-sidebar [class.collapsed]="sidebar.collapsed()" />
      }
      <!-- Sits in the seam between the two, as a zero-width flex item — see
           the component for why the handle isn't inside the rail. -->
      @if (showSidebarResizer()) {
        <app-sidebar-resizer />
      }
      @if (showMobileBackdrop()) {
        <div class="sidebar-backdrop" (click)="sidebar.collapse()"></div>
      }
      <div class="content-area">
        @if (userLoadFailed()) {
          <div class="pending-approval">
            <div class="pending-approval-card" role="alert">
              <app-icon size="inherit" class="pending-icon">cloud_off</app-icon>
              <p>{{ userLoadErrorKey() | transloco }}</p>
              <div class="load-failed-actions">
                <button class="pending-logout" (click)="retryUserLoad()">{{ 'workspaces.list.retry' | transloco }}</button>
                <button class="pending-logout" (click)="userService.logout()">{{ 'nav.logout' | transloco }}</button>
              </div>
            </div>
          </div>
        } @else if (pendingApproval()) {
          <div class="pending-approval">
            <div class="pending-approval-card">
              <app-icon size="inherit" class="pending-icon">hourglass_empty</app-icon>
              <h2>Account Pending Approval</h2>
              <p>Your account has been created but an administrator needs to approve it before you can access the system.</p>
              <p class="pending-detail">You'll get full access as soon as an administrator approves your account.</p>
              <button class="pending-logout" (click)="userService.logout()">Logout</button>
            </div>
          </div>
        } @else {
          @if (!canvasPopoutRoute()) {
            <app-readiness-gate-banner />
            <app-empty-catalog-banner />
            <app-view-mode-banner />
            <app-live-talk-bar />
          }
          <div class="route-content">
            <router-outlet />
          </div>
        }
      </div>
    </div>
    <!-- Out here and not in the rail: the phone's drawer has a transform,
         and a fixed dialog in it would cover the drawer alone. -->
    @if (showSidebar()) {
      <app-search-dialog />
    }
    <app-toast-container />
  `,
  styles: [
    `
      :host {
        display: flex;
        flex-direction: column;
        height: 100vh;
        height: 100dvh;
        overflow: hidden;
      }

      .app-container {
        display: flex;
        flex: 1;
        min-height: 0;
        width: 100%;
        overflow: hidden;
      }

      app-pwa-banner,
      app-readiness-gate-banner,
      app-empty-catalog-banner,
      app-view-mode-banner,
      app-live-talk-bar {
        flex-shrink: 0;
      }

      .content-area {
        flex: 1;
        display: flex;
        flex-direction: column;
        min-width: 0;
        min-height: 0;
        overflow: hidden;
        position: relative;
      }

      /* Routed hosts do not receive this component's scoped style attribute.
         Size a shell-owned wrapper so their height: 100% uses only the space
         left below the banners, including when banner text wraps. */
      .route-content {
        flex: 1;
        min-width: 0;
        min-height: 0;
        overflow: hidden;
        position: relative;
      }

      .pending-approval {
        display: flex;
        align-items: center;
        justify-content: center;
        height: 100%;
        padding: 2rem;
        background: var(--app-bg);
      }

      .pending-approval-card {
        text-align: center;
        max-width: 480px;
        padding: 3rem 2.5rem;
        border-radius: var(--radius-surface);
        background: var(--surface-0);
        border: 1px solid var(--border-color);
      }

      .pending-icon {
        font-size: 3rem;
        color: var(--text-muted);
        display: block;
        margin-bottom: 1rem;
      }

      .pending-approval-card h2 {
        margin: 0 0 1rem;
        color: var(--text-primary);
        font-size: 1.5rem;
        font-weight: 600;
      }

      .pending-approval-card p {
        margin: 0 0 0.75rem;
        color: var(--text-secondary);
        line-height: 1.6;
      }

      .pending-detail {
        font-size: 0.875rem;
        color: var(--text-muted);
      }

      .pending-logout {
        margin-top: 1.5rem;
        padding: 0.625rem 2rem;
        border: 1px solid var(--border-color);
        border-radius: var(--radius-control);
        background: transparent;
        color: var(--text-secondary);
        font-size: 0.875rem;
        cursor: pointer;
        transition: all 0.15s ease;
      }

      .pending-logout:hover {
        background: var(--surface-1);
        color: var(--text-primary);
      }

      .load-failed-actions {
        display: flex;
        flex-wrap: wrap;
        justify-content: center;
        gap: 0.75rem;
      }

      .sidebar-backdrop {
        display: none;
      }

      @media (max-width: 768px) {
        /* Sidebar overlay on mobile */
        app-sidebar {
          position: fixed;
          top: 0;
          left: 0;
          z-index: 1000;
          height: 100dvh;
          transform: translateX(-100%);
          transition: transform 0.3s cubic-bezier(0.4, 0, 0.2, 1);
          will-change: transform;
        }

        app-sidebar:not(.collapsed) {
          transform: translateX(0);
        }

        .sidebar-backdrop {
          display: block;
          position: fixed;
          inset: 0;
          background: rgba(17, 17, 27, 0.6);
          backdrop-filter: blur(4px);
          z-index: 999;
          transition: opacity 0.3s cubic-bezier(0.4, 0, 0.2, 1);
        }

      }
    `,
  ],
})
export class App implements OnInit {
  private readonly viewport = inject(ViewportService);
  readonly userService = inject(UserService);
  private readonly registry = inject(ComponentRegistryService);
  readonly sidebar = inject(SidebarService);
  private readonly actionCenter = inject(ActionCenterService);
  private readonly router = inject(Router);
  private readonly activatedRoute = inject(ActivatedRoute);
  private readonly destroyRef = inject(DestroyRef);
  private readonly document = inject(DOCUMENT);
  readonly canvasPopoutRoute = signal(false);

  readonly showSidebar = computed(
    () => !this.canvasPopoutRoute() &&
      this.userService.isAuthenticated() &&
      this.userService.isApproved(),
  );

  /** The rail is only resizable where it's a rail: below 768px it's an
   *  overlay drawer at a fixed width, and a collapsed rail has no edge to
   *  drag. */
  readonly showSidebarResizer = computed(
    () => this.showSidebar() && !this.viewport.isMobile() && !this.sidebar.collapsed(),
  );

  readonly showMobileBackdrop = computed(
    () => this.viewport.isMobile() && !this.sidebar.collapsed() && this.showSidebar(),
  );

  /** Show the pending-approval screen when authenticated but not yet approved. */
  readonly pendingApproval = computed(
    () => this.userService.isAuthenticated() && !this.userService.isApproved(),
  );

  /** The bootstrap user read failed: show Retry / Log out, not a blank shell. */
  readonly userLoadFailed = computed(() => this.userService.loadState() === 'failed');

  /** Proxy answers (502/503/504) mean the orchestrator is down, as does no answer. */
  readonly userLoadErrorKey = computed(() => {
    const status = this.userService.loadErrorStatus() ?? 0;
    if (status === 0 || status === 502 || status === 503 || status === 504) {
      return 'errors.http.network';
    }
    return status >= 500 ? 'errors.http.5xx' : 'errors.http.4xx';
  });

  /**
   * Start over: a reload re-runs the bootstrap and the first navigation,
   * which the auth guard refused while the user could not be loaded.
   */
  retryUserLoad(): void {
    this.document.defaultView?.location.reload();
  }

  constructor() {
    const updateShellMode = () => {
      let route = this.activatedRoute;
      while (route.firstChild) route = route.firstChild;
      this.canvasPopoutRoute.set(route.snapshot.data['canvasPopout'] === true);
    };
    updateShellMode();
    this.router.events.pipe(
      filter((event): event is NavigationEnd => event instanceof NavigationEnd),
      takeUntilDestroyed(this.destroyRef),
    ).subscribe(updateShellMode);

    // Lock body scroll when mobile sidebar is open
    effect(() => {
      if (this.viewport.isMobile() && !this.sidebar.collapsed()) {
        document.body.style.overflow = 'hidden';
      } else {
        document.body.style.overflow = '';
      }
    });

    // Open the always-on notification SSE as soon as the user is signed
    // in and approved. Previously this was lazy-initialised inside the
    // Inbox page's ngOnInit, which meant `/notifications/events` wasn't
    // open while the user was on /sessions creating a new chat — so
    // `session.lifecycle` events never reached the cockpit before they
    // were emitted. ``initSSE()`` is idempotent (guarded by its own
    // `sseInitialized` flag), safe to call any time the predicate flips.
    effect(() => {
      if (this.userService.isAuthenticated() && this.userService.isApproved()) {
        this.actionCenter.initSSE();
      }
    });
  }

  ngOnInit(): void {
    this.registerComponents();
  }

  private registerComponents(): void {
    this.registry.register({
      type: 'placeholder-a',
      displayName: 'Workspace',
      load: () =>
        import('./workbench/components/placeholders/placeholder-a.component').then((m) => m.PlaceholderAComponent),
    });

    this.registry.register({
      type: 'placeholder-b',
      displayName: 'Agent Chat',
      load: () =>
        import('./workbench/components/placeholders/placeholder-b.component').then((m) => m.PlaceholderBComponent),
    });

    this.registry.register({
      type: 'placeholder-c',
      displayName: 'Database',
      load: () =>
        import('./workbench/components/placeholders/placeholder-c.component').then((m) => m.PlaceholderCComponent),
    });

    this.registry.register({
      type: 'db-table',
      displayName: 'PostgreSQL Tables',
      load: () =>
        import('./workbench/components/db-table/db-table.component').then((m) => m.DbTableComponent),
    });

    this.registry.register({
      type: 'agent-activity',
      displayName: 'Agent Activity',
      load: () =>
        import('./workbench/components/agent-activity/agent-activity.component').then((m) => m.AgentActivityComponent),
    });

    this.registry.register({
      type: 'request-viewer',
      displayName: 'Request Viewer',
      load: () =>
        import('./workbench/components/request-viewer/request-viewer.component').then((m) => m.RequestViewerComponent),
    });

    this.registry.register({
      type: 'graph-timeline',
      displayName: 'Graph Timeline',
      load: () =>
        import('./workbench/components/graph-timeline/graph-timeline.component').then((m) => m.GraphTimelineComponent),
    });

    this.registry.register({
      type: 'todo-list',
      displayName: 'Todo List',
      load: () =>
        import('./views/todos/todo-list.component').then((m) => m.TodoListComponent),
    });

    this.registry.register({
      type: 'agent-chat',
      displayName: 'Chat History',
      load: () =>
        import('./views/chat-history/chat-history.component').then((m) => m.ChatHistoryComponent),
    });

    this.registry.register({
      type: 'agent-list',
      displayName: 'Agents',
      load: () =>
        import('./views/agents/agent-list.component').then((m) => m.AgentListComponent),
    });

    this.registry.register({
      type: 'job-list',
      displayName: 'Jobs',
      load: () =>
        import('./views/jobs/job-list.component').then((m) => m.JobListComponent),
    });

    this.registry.register({
      type: 'job-create',
      displayName: 'New Job',
      load: () =>
        import('./views/create/job-create.component').then((m) => m.JobCreateComponent),
    });

    this.registry.register({
      type: 'statistics',
      displayName: 'Statistics',
      load: () =>
        import('./views/statistics/statistics.component').then((m) => m.StatisticsComponent),
    });

    this.registry.register({
      type: 'datasource-list',
      displayName: 'Connectors',
      load: () =>
        import('./views/datasources/datasource-list-loader.component').then((m) => m.DatasourceListLoaderComponent),
    });

    this.registry.register({
      type: 'experts-list',
      displayName: 'Experts',
      load: () =>
        import('./views/experts/experts-list.component').then((m) => m.ExpertsListComponent),
    });

    this.registry.register({
      type: 'job-review',
      displayName: 'Job Review',
      load: () =>
        import('./views/job-review/job-review.component').then((m) => m.JobReviewComponent),
    });

    this.registry.register({
      type: 'workspace-browser',
      displayName: 'Workspace Browser',
      load: () =>
        import('./views/workspace-browser/workspace-browser.component').then((m) => m.WorkspaceBrowserComponent),
    });

    this.registry.register({
      type: 'project-list',
      displayName: 'Projects',
      load: () =>
        import('./views/projects/project-list.component').then((m) => m.ProjectListPageComponent),
    });

    this.registry.register({
      type: 'memory-panel',
      displayName: 'Memory Panel',
      load: () =>
        import('./workbench/components/memory-panel/memory-panel.component').then((m) => m.MemoryPanelComponent),
    });

    this.registry.register({
      type: 'action-center',
      displayName: 'Action Center',
      load: () =>
        import('./views/inbox/inbox-page.component').then((m) => m.InboxPageComponent),
    });

    this.registry.register({
      type: 'config-editor',
      displayName: 'Config Editor',
      load: () =>
        import('./views/config-editor/config-editor.component').then((m) => m.ConfigEditorComponent),
    });

    // The legion's full view as a panel (owner, 2026-12-08): it measures its
    // own width, so it folds to whatever the panel holds.
    this.registry.register({
      type: 'legion',
      displayName: 'Legion',
      load: () =>
        import('./views/legion/legion-page.component').then((m) => m.LegionPageComponent),
    });
  }
}
