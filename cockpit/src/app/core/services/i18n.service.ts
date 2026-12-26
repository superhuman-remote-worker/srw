import {DOCUMENT} from '@angular/common';
import {effect, inject, Injectable, signal} from '@angular/core';
import {catchError, EMPTY, firstValueFrom, map, Observable, Subject, switchMap, take} from 'rxjs';
import {TranslocoService} from '@jsverse/transloco';
import {SettingsService} from './settings.service';

export type SupportedLang = 'en' | 'de-DE';
export const SUPPORTED_LANGS: readonly SupportedLang[] = ['en', 'de-DE'] as const;
export const DEFAULT_LANG: SupportedLang = 'en';

/**
 * Owns language resolution and propagation.
 *
 * Resolution order at bootstrap: user preference → browser locale → default.
 * Runtime changes go through `setLanguage`, which persists the choice via
 * SettingsService.
 *
 * A language becomes active only once its file is there. Transloco announces
 * a language when it is chosen and says nothing when the file arrives, so a
 * text read in between (a `computed`, a one-off `translate()`) would keep the
 * raw key.
 */
@Injectable({ providedIn: 'root' })
export class I18nService {
  private readonly transloco = inject(TranslocoService);
  private readonly settings = inject(SettingsService);
  private readonly document = inject(DOCUMENT);

  /** Mirrors TranslocoService.getActiveLang() — safe to read in templates. */
  readonly activeLang = signal<SupportedLang>(DEFAULT_LANG);

  /** The language to switch to; a later choice drops one still loading. */
  private readonly chosen = new Subject<SupportedLang>();

  constructor() {
    this.chosen.pipe(
      switchMap((lang) => this.transloco.load(lang).pipe(
        take(1),
        map(() => lang),
        catchError(() => EMPTY),
      )),
    ).subscribe((lang) => {
      if (lang !== this.transloco.getActiveLang()) this.transloco.setActiveLang(lang);
    });

    this.transloco.langChanges$.subscribe((lang) => {
      const active = this.toSupported(lang) ?? DEFAULT_LANG;
      this.activeLang.set(active);
      // Screen readers choose their voice by it, browsers their hyphenation.
      this.document.documentElement.lang = active;
    });

    // When preferences load (or are updated), switch to the stored language
    // if it differs from the active one. Runs in an injection context so
    // the effect cleans up with the service.
    effect(() => {
      const pref = this.settings.preferences()?.language;
      const target = this.toSupported(pref ?? null);
      if (target) this.chosen.next(target);
    });
  }

  /**
   * Synchronous initial resolution from the browser's preferred languages.
   * Called from APP_INITIALIZER, which waits for the answer: it comes once the
   * language file is there (or cannot be loaded), so first paint has its texts
   * in the right locale. Preferences may arrive later via the effect above.
   */
  async applyInitialLanguage(): Promise<void> {
    const resolved = this.fromBrowser() ?? DEFAULT_LANG;
    this.transloco.setActiveLang(resolved);
    this.activeLang.set(resolved);
    await firstValueFrom(this.transloco.load(resolved), {defaultValue: null}).catch(() => null);
  }

  /** User-triggered change: apply once loaded, persist to backend. */
  setLanguage(lang: SupportedLang): Observable<{ status: string }> {
    this.chosen.next(lang);
    return this.settings.updatePreferences({ language: lang });
  }

  private fromBrowser(): SupportedLang | null {
    if (typeof navigator === 'undefined') return null;
    const candidates = [navigator.language, ...(navigator.languages ?? [])];
    for (const cand of candidates) {
      const match = this.toSupported(cand);
      if (match) return match;
    }
    return null;
  }

  private toSupported(lang: string | null | undefined): SupportedLang | null {
    if (!lang) return null;
    if (lang === 'de-DE' || lang === 'de' || lang.startsWith('de-')) return 'de-DE';
    if (lang === 'en' || lang.startsWith('en-') || lang.startsWith('en_')) return 'en';
    return null;
  }
}
