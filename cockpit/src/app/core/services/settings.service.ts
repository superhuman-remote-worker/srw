import { computed, inject, Injectable, signal } from '@angular/core';
import { HttpClient } from '@angular/common/http';
import { catchError, defer, Observable, of, tap, throwError } from 'rxjs';
import {
  ResolvedDefaults,
  SubscriptionAccount,
  SubscriptionLogin,
  SubscriptionsStatus,
  SubscriptionUsage,
  UserSettings,
} from '../models/api.model';
import { environment } from '../environment';
import type { MainCloudPage } from '../models/main-cloud.model';
import { browserTimezone } from '../util/zoned-time';
import { AdminProvidersService } from './admin-providers.service';
import { ReadinessService } from './readiness.service';
import {
  type PreferencesLoad,
  readLegionMirror,
  restoreLegionMirror,
  writeLegionMirror,
} from '../util/legion-switch';

@Injectable({ providedIn: 'root' })
export class SettingsService {
  private readonly http = inject(HttpClient);
  private readonly readiness = inject(ReadinessService);
  private readonly adminProviders = inject(AdminProvidersService);
  private readonly baseUrl = environment.apiUrl;

  /** Current user's preference settings (user overrides only). */
  readonly preferences = signal<UserSettings>({});

  /** The person's time zone; the browser's until they have one. */
  readonly timezone = computed(() => this.preferences().timezone || browserTimezone());

  /** How the latest `loadPreferences()` ended: `'pending'` until the first
   * answer or failure, then `'answered'` or `'failed'` (each reload sets it
   * again). Until an answer `preferences` is `{}` and says nothing about the
   * account; the New chat screen's legion switch decides on it
   * (core/util/legion-switch.ts). */
  readonly preferencesLoad = signal<PreferencesLoad>('pending');

  /** True once the first `loadPreferences()` has answered or failed. */
  readonly preferencesLoaded = computed(() => this.preferencesLoad() !== 'pending');

  /** Resolved framework/env defaults for every preference field. */
  readonly resolvedDefaults = signal<ResolvedDefaults>({});

  /** Stored model preferences the server reports as unavailable (path → reason). */
  readonly unavailablePreferences = signal<Record<string, string>>({});

  // ── User Preferences ──────────────────────────────────────────────

  /** `fillTimezone` (at start-up): an account without a time zone gets this browser's. */
  loadPreferences({ fillTimezone = false } = {}): void {
    this.http
      .get<UserSettings>(`${this.baseUrl}/settings/preferences`)
      .pipe(catchError(() => of(null)))
      .subscribe((answer) => {
        const prefs = answer ?? ({} as UserSettings);
        const resolved = prefs._resolved ?? {};
        delete prefs._resolved;
        const unavailable = prefs._unavailable ?? {};
        delete prefs._unavailable;
        // The legion switch's device mirror follows the account (absent = on);
        // a failed load leaves it as it was for the next first paint.
        if (answer) writeLegionMirror(prefs.legion_view !== false);
        this.resolvedDefaults.set(resolved);
        this.unavailablePreferences.set(unavailable);
        this.preferences.set(prefs);
        this.preferencesLoad.set(answer ? 'answered' : 'failed');
        if (answer && fillTimezone && !prefs.timezone) this.saveBrowserTimezone();
      });
  }

  private saveBrowserTimezone(): void {
    const timezone = browserTimezone();
    this.http
      .patch(`${this.baseUrl}/settings/preferences`, { timezone })
      .pipe(catchError(() => of(null)))
      .subscribe((saved) => {
        if (saved) this.preferences.update((prefs) => ({ timezone, ...prefs }));
      });
  }

  updatePreferences(settings: Partial<UserSettings>): Observable<{ status: string }> {
    return this.http
      .patch<{ status: string }>(`${this.baseUrl}/settings/preferences`, settings)
      .pipe(tap(() => this.loadPreferences()));
  }

  /**
   * Show or hide the legion on the New chat screen for this account. The
   * switch and the device mirror follow at once, so the landing and the
   * Settings switch agree before the server answers; a refused save puts both
   * back and errors. Nothing happens until the result is subscribed.
   */
  setLegionView(on: boolean): Observable<{ status: string }> {
    return defer(() => {
      const previous = this.preferences().legion_view;
      const previousMirror = readLegionMirror();
      this.preferences.update((prefs) => ({ ...prefs, legion_view: on }));
      writeLegionMirror(on);
      return this.updatePreferences({ legion_view: on }).pipe(
        catchError((err: unknown) => {
          this.preferences.update((prefs) => ({ ...prefs, legion_view: previous }));
          restoreLegionMirror(previousMirror);
          return throwError(() => err);
        }),
      );
    });
  }

  // ── AI Subscriptions (Admin) ──────────────────────────────────
  //
  // One surface for every subscription product the proxy can sign in to.
  // The orchestrator owns the provider registry, the login sessions and the
  // management credential; the browser only ever sees an SRW login id.

  /** Proxy reachability, supported providers and connected accounts. */
  getSubscriptionsStatus(): Observable<SubscriptionsStatus> {
    return this.http.get<SubscriptionsStatus>(`${this.baseUrl}/subscriptions/status`).pipe(
      catchError(() =>
        of<SubscriptionsStatus>({
          reachable: false,
          connected: false,
          proxy_url: null,
          error: null,
          accounts: [],
          model_count: 0,
          providers: [],
        }),
      ),
    );
  }

  getSubscriptionAccounts(): Observable<{ accounts: SubscriptionAccount[] }> {
    return this.http
      .get<{ accounts: SubscriptionAccount[] }>(`${this.baseUrl}/subscriptions/accounts`)
      .pipe(catchError(() => of({ accounts: [] })));
  }

  /**
   * Usage for one account. Degrades to `available: false` rather than throwing,
   * and never renders a zero for a provider without a reader.
   */
  getSubscriptionUsage(accountId: string): Observable<SubscriptionUsage> {
    return this.http
      .get<SubscriptionUsage>(
        `${this.baseUrl}/subscriptions/accounts/${encodeURIComponent(accountId)}/usage`,
      )
      .pipe(catchError(() => of<SubscriptionUsage>({ available: false, reason: 'unavailable' })));
  }

  disconnectSubscriptionAccount(accountId: string): Observable<{ status: string }> {
    return this.http
      .delete<{ status: string }>(
        `${this.baseUrl}/subscriptions/accounts/${encodeURIComponent(accountId)}`,
      )
      .pipe(
        tap(() => {
          this.readiness.load();
          this.adminProviders.loadSubscriptionAvailability();
        }),
      );
  }

  startSubscriptionLogin(provider: string): Observable<SubscriptionLogin> {
    return this.http.post<SubscriptionLogin>(`${this.baseUrl}/subscriptions/logins`, { provider });
  }

  pollSubscriptionLogin(loginId: string): Observable<SubscriptionLogin> {
    return this.http.get<SubscriptionLogin>(
      `${this.baseUrl}/subscriptions/logins/${encodeURIComponent(loginId)}`,
    );
  }

  /** Relay a pasted browser callback. Parsed server-side; never used as a URL. */
  submitSubscriptionCallback(loginId: string, url: string): Observable<SubscriptionLogin> {
    return this.http
      .post<SubscriptionLogin>(
        `${this.baseUrl}/subscriptions/logins/${encodeURIComponent(loginId)}/callback`,
        { url },
      )
      .pipe(
        tap(() => {
          this.readiness.load();
          this.adminProviders.loadSubscriptionAvailability();
        }),
      );
  }

  cancelSubscriptionLogin(loginId: string): Observable<SubscriptionLogin> {
    return this.http.delete<SubscriptionLogin>(
      `${this.baseUrl}/subscriptions/logins/${encodeURIComponent(loginId)}`,
    );
  }

  // ── Main cloud (admin) ──────────────────────────────────────

  /** The read-only Main cloud page: Helm configures the main cloud. */
  getMainCloud(): Observable<MainCloudPage> {
    return this.http.get<MainCloudPage>(`${this.baseUrl}/admin/main-cloud`);
  }
}
