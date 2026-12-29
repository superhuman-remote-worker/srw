import {ChangeDetectionStrategy, Component, computed, inject, OnInit} from '@angular/core';
import {RouterLink} from '@angular/router';
import {ReadinessService} from '../../core/services/readiness.service';
import {UserService} from '../../core/services/user.service';

/**
 * Persistent top banner that reads ``GET /api/system/readiness`` and shows
 * the onboarding checklist when the runtime isn't ready:
 *
 *   1. At least one provider key or endpoint configured.
 *   2. An enabled model for each required role, possibly the same model.
 *   3. A default model pinned for each required capability.
 *   4. A DB-backed application expert selected for workers and sessions.
 *
 * Each step deep-links to the admin page that resolves it. Non-admin users
 * see a "contact your admin" message instead — the underlying readiness
 * data is the same, but they can't fix it themselves.
 *
 * The banner is the cockpit-side companion to the dispatcher's 503 hard-
 * fail (`/api/jobs` and `/api/persistent/threads`): together they replace
 * the v1 path where the cockpit happily created a session but dispatch
 * silently failed at api.openai.com with `not-needed`.
 */
@Component({
  selector: 'app-readiness-gate-banner',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [RouterLink],
  template: `
    @if (shouldShow()) {
      <div class="readiness-banner" role="alert">
        <div class="banner-header">
          <strong>System not ready.</strong>
          @if (isAdmin()) {
            <span>Finish setup to enable jobs and sessions.</span>
          } @else {
            <span>Ask an administrator to finish setup before launching jobs or sessions.</span>
          }
        </div>
        @if (isAdmin()) {
          <ol class="banner-steps">
            <li [class.done]="hasProvider() && !needsChatModel()">
              @if (hasProvider() && !needsChatModel()) {
                ✓ <span>Provider or endpoint configured</span>
              } @else {
                <a routerLink="/admin/subscriptions" class="banner-link">Connect an AI subscription</a>
                or <a routerLink="/admin/models" class="banner-link">set up a provider key or endpoint</a>
              }
            </li>
            <li [class.done]="hasAllCapabilities()">
              @if (hasAllCapabilities()) {
                ✓ <span>Required models added</span>
              } @else {
                <a routerLink="/admin/models" [queryParams]="{tab: 'catalog'}" class="banner-link">
                  Add a model for {{ missingCapabilitiesText() }}
                </a>
                @if (needsChatModel()) {
                  <span>One model with tool calling can cover both chat and auxiliary.</span>
                }
              }
            </li>
            <li [class.done]="hasAllDefaults()">
              @if (hasAllDefaults()) {
                ✓ <span>Required defaults pinned</span>
              } @else if (missingDefaultsText()) {
                <a routerLink="/admin/models" [queryParams]="{tab: 'defaults'}" class="banner-link">
                  Pin defaults for {{ missingDefaultsText() }}
                </a>
              } @else {
                <span>SRW picks a default automatically when you add a model for a required role.</span>
              }
            </li>
            <li [class.done]="hasAllExpertDefaults()">
              @if (hasAllExpertDefaults()) {
                ✓ <span>Application expert defaults selected</span>
              } @else {
                <a routerLink="/admin/grants" class="banner-link">
                  Select application experts for {{ missingExpertDefaultsText() }}
                </a>
              }
            </li>
          </ol>
        }
      </div>
    }
  `,
  styles: [`
    .readiness-banner {
      padding: 12px 16px;
      background: color-mix(in srgb, var(--danger) 12%, transparent);
      border-bottom: 1px solid color-mix(in srgb, var(--danger) 40%, transparent);
      color: var(--danger);
      font-size: 13px;
      line-height: 1.5;
    }
    .banner-header {
      display: flex;
      gap: 8px;
      align-items: baseline;
      flex-wrap: wrap;
    }
    .banner-steps {
      margin: 8px 0 0 22px;
      padding: 0;
    }
    .banner-steps li {
      margin: 4px 0;
    }
    .banner-steps li.done {
      color: var(--text-muted);
    }
    .banner-link {
      color: inherit;
      font-weight: 600;
      text-decoration: underline;
      cursor: pointer;
      margin-right: 6px;
    }
  `],
})
export class ReadinessGateBannerComponent implements OnInit {
  private readonly readiness = inject(ReadinessService);
  private readonly userService = inject(UserService);

  readonly isAdmin = computed(
    () => this.userService.currentUser()?.is_admin === true,
  );

  readonly shouldShow = computed(() => {
    if (!this.userService.isAuthenticated()) return false;
    if (!this.readiness.loaded()) return false;
    return this.readiness.readiness().ready === false;
  });

  readonly hasProvider = computed(() => {
    return this.readiness.readiness().missing_providers.length === 0;
  });

  readonly needsChatModel = computed(() =>
    this.readiness.readiness().missing_capabilities.some(cap => cap === 'chat' || cap === 'auxiliary'),
  );

  readonly hasAllCapabilities = computed(() => {
    return this.readiness.readiness().missing_capabilities.length === 0;
  });

  readonly hasAllDefaults = computed(() => {
    // Step 3 stays incomplete until step 2 is — backend reports
    // missing_defaults=[] when no catalog rows exist (you can't pin
    // defaults that don't exist), but showing ✓ at that point misleads
    // the operator into thinking they're further along than they are.
    if (!this.hasAllCapabilities()) return false;
    return this.readiness.readiness().missing_defaults.length === 0;
  });

  readonly missingCapabilitiesText = computed(() => {
    return this.readiness.readiness().missing_capabilities.join(', ');
  });

  readonly missingDefaultsText = computed(() => {
    return this.readiness.readiness().missing_defaults.join(', ');
  });

  readonly hasAllExpertDefaults = computed(() => {
    return (this.readiness.readiness().missing_expert_defaults ?? []).length === 0;
  });

  readonly missingExpertDefaultsText = computed(() => {
    return (this.readiness.readiness().missing_expert_defaults ?? []).join(', ');
  });

  ngOnInit(): void {
    this.readiness.load();
  }
}
