import {afterEach, beforeEach, describe, expect, it, vi} from 'vitest';
import {computed, signal} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {Subject, of} from 'rxjs';
import {provideTransloco, Translation, TranslocoService} from '@jsverse/transloco';
import {SettingsService} from './settings.service';
import {I18nService} from './i18n.service';

function buildMocks(opts: { preferences?: Record<string, unknown> } = {}) {
  const langChanges$ = new Subject<string>();
  let currentLang = 'en';
  const transloco = {
    setActiveLang: vi.fn((lang: string) => {
      currentLang = lang;
      langChanges$.next(lang);
    }),
    getActiveLang: vi.fn(() => currentLang),
    load: vi.fn(() => of({})),
    langChanges$,
  };

  // Real signal so that the effect() inside I18nService tracks changes.
  const preferences = signal<Record<string, unknown>>(opts.preferences ?? {});
  const settings = {
    preferences,
    updatePreferences: vi.fn().mockReturnValue(of({ status: 'ok' })),
  };

  return { transloco, settings };
}

function configure(mocks: ReturnType<typeof buildMocks>) {
  TestBed.configureTestingModule({
    providers: [
      I18nService,
      { provide: TranslocoService, useValue: mocks.transloco },
      { provide: SettingsService, useValue: mocks.settings },
    ],
  });
}

function setNavigatorLanguages(languages: string[]) {
  Object.defineProperty(globalThis.navigator, 'language', {
    value: languages[0],
    configurable: true,
  });
  Object.defineProperty(globalThis.navigator, 'languages', {
    value: languages,
    configurable: true,
  });
}

describe('I18nService', () => {
  const origLang = (globalThis.navigator as any).language;
  const origLangs = (globalThis.navigator as any).languages;

  beforeEach(() => {
    TestBed.resetTestingModule();
  });

  afterEach(() => {
    Object.defineProperty(globalThis.navigator, 'language', { value: origLang, configurable: true });
    Object.defineProperty(globalThis.navigator, 'languages', { value: origLangs, configurable: true });
    vi.clearAllMocks();
  });

  it('tells the browser, and with it a screen reader, which language the page is in', () => {
    const mocks = buildMocks();
    configure(mocks);
    TestBed.inject(I18nService).setLanguage('de-DE');
    expect(document.documentElement.lang).toBe('de-DE');
    TestBed.inject(I18nService).setLanguage('en');
    expect(document.documentElement.lang).toBe('en');
  });

  describe('applyInitialLanguage', () => {
    it('resolves de-DE from browser language', () => {
      setNavigatorLanguages(['de-DE', 'de', 'en']);
      const mocks = buildMocks();
      configure(mocks);
      const service = TestBed.inject(I18nService);

      service.applyInitialLanguage();

      expect(mocks.transloco.setActiveLang).toHaveBeenCalledWith('de-DE');
      expect(service.activeLang()).toBe('de-DE');
    });

    it('normalizes de-AT to de-DE', () => {
      setNavigatorLanguages(['de-AT']);
      const mocks = buildMocks();
      configure(mocks);
      const service = TestBed.inject(I18nService);

      service.applyInitialLanguage();
      expect(mocks.transloco.setActiveLang).toHaveBeenCalledWith('de-DE');
    });

    it('normalizes en-GB to en', () => {
      setNavigatorLanguages(['en-GB']);
      const mocks = buildMocks();
      configure(mocks);
      const service = TestBed.inject(I18nService);

      service.applyInitialLanguage();
      expect(mocks.transloco.setActiveLang).toHaveBeenCalledWith('en');
    });

    it('falls back to en when browser lang is unsupported', () => {
      setNavigatorLanguages(['fr-FR', 'ja']);
      const mocks = buildMocks();
      configure(mocks);
      const service = TestBed.inject(I18nService);

      service.applyInitialLanguage();
      expect(mocks.transloco.setActiveLang).toHaveBeenCalledWith('en');
    });

    it('picks first supported language when primary is unsupported', () => {
      setNavigatorLanguages(['fr-FR', 'de-DE', 'en']);
      const mocks = buildMocks();
      configure(mocks);
      const service = TestBed.inject(I18nService);

      service.applyInitialLanguage();
      expect(mocks.transloco.setActiveLang).toHaveBeenCalledWith('de-DE');
    });
  });

  describe('setLanguage', () => {
    it('updates transloco and persists via settings', () => {
      const mocks = buildMocks();
      configure(mocks);
      const service = TestBed.inject(I18nService);

      service.setLanguage('de-DE').subscribe();

      expect(mocks.transloco.setActiveLang).toHaveBeenCalledWith('de-DE');
      expect(mocks.settings.updatePreferences).toHaveBeenCalledWith({ language: 'de-DE' });
      expect(service.activeLang()).toBe('de-DE');
    });
  });

  describe('langChanges$ subscription', () => {
    it('mirrors transloco active lang into the activeLang signal', () => {
      const mocks = buildMocks();
      configure(mocks);
      const service = TestBed.inject(I18nService);

      mocks.transloco.setActiveLang('de-DE');
      expect(service.activeLang()).toBe('de-DE');

      mocks.transloco.setActiveLang('en');
      expect(service.activeLang()).toBe('en');
    });
  });

  describe('preference → transloco propagation', () => {
    it('applies a pre-existing de-DE preference via the effect', () => {
      const mocks = buildMocks({ preferences: { language: 'de-DE' } });
      configure(mocks);
      const service = TestBed.inject(I18nService);

      // Trigger effect flush.
      TestBed.tick();

      expect(mocks.transloco.setActiveLang).toHaveBeenCalledWith('de-DE');
      expect(service.activeLang()).toBe('de-DE');
    });

    it('switches lang when preference changes from en to de-DE', () => {
      const mocks = buildMocks({ preferences: { language: 'en' } });
      configure(mocks);
      const service = TestBed.inject(I18nService);
      TestBed.tick();

      mocks.transloco.setActiveLang.mockClear();
      mocks.settings.preferences.set({ language: 'de-DE' });
      TestBed.tick();

      expect(mocks.transloco.setActiveLang).toHaveBeenCalledWith('de-DE');
    });
  });

  // Whatever caches a text (a computed, a one-off translate()) keeps what it
  // got: a key read before the language file is there stays on the page raw.
  describe('while a language file is on its way', () => {
    const files: Record<string, Subject<Translation>> = {};

    function withRealTransloco(preferences: Record<string, unknown> = {}) {
      files['en'] = new Subject();
      files['de-DE'] = new Subject();
      const {settings} = buildMocks({preferences});
      TestBed.configureTestingModule({
        providers: [
          provideTransloco({
            config: {
              availableLangs: ['en', 'de-DE'], defaultLang: 'en', fallbackLang: 'en',
              reRenderOnLangChange: true, prodMode: true, failedRetries: 0,
              missingHandler: {logMissingKey: false},
            },
            loader: class {
              getTranslation(lang: string) { return files[lang]; }
            },
          }),
          {provide: SettingsService, useValue: settings},
        ],
      });
      const service = TestBed.inject(I18nService);
      const transloco = TestBed.inject(TranslocoService);
      const text = computed(() => {
        service.activeLang();
        return transloco.translate('greeting');
      });
      return {service, settings, text};
    }
    const arrive = (lang: string, greeting: string) => {
      files[lang].next({greeting});
      files[lang].complete();
    };
    const settled = () => new Promise((done) => setTimeout(done));

    it('holds the start back until the first one is there', async () => {
      setNavigatorLanguages(['en-US']);
      const {service, text} = withRealTransloco();
      let started = false;
      void Promise.resolve(service.applyInitialLanguage()).then(() => (started = true));
      await settled();
      expect(started).toBe(false);

      arrive('en', 'Hello');
      await settled();
      expect(started).toBe(true);
      expect(text()).toBe('Hello');
    });

    it('starts all the same when the first one cannot be loaded', async () => {
      setNavigatorLanguages(['en-US']);
      const {service} = withRealTransloco();
      const started = Promise.resolve(service.applyInitialLanguage()).then(() => 'started');
      files['en'].error(new Error('offline'));
      await expect(started).resolves.toBe('started');
    });

    it('keeps the old language until the preferred one is there', async () => {
      setNavigatorLanguages(['en-US']);
      const {service, settings, text} = withRealTransloco();
      void service.applyInitialLanguage();
      arrive('en', 'Hello');
      await settled();
      expect(text()).toBe('Hello');

      settings.preferences.set({language: 'de-DE'});
      TestBed.tick();
      expect(text()).toBe('Hello');
      expect(service.activeLang()).toBe('en');

      arrive('de-DE', 'Hallo');
      expect(text()).toBe('Hallo');
      expect(service.activeLang()).toBe('de-DE');
    });

    it('does not switch to a preference that was taken back', async () => {
      setNavigatorLanguages(['en-US']);
      const {service, settings, text} = withRealTransloco();
      void service.applyInitialLanguage();
      arrive('en', 'Hello');
      await settled();

      settings.preferences.set({language: 'de-DE'});
      TestBed.tick();
      settings.preferences.set({language: 'en'});
      TestBed.tick();
      arrive('de-DE', 'Hallo');
      expect(service.activeLang()).toBe('en');
      expect(text()).toBe('Hello');
    });

    it('does not switch to a language the user has left again', async () => {
      setNavigatorLanguages(['en-US']);
      const {service, text} = withRealTransloco();
      void service.applyInitialLanguage();
      arrive('en', 'Hello');
      await settled();

      service.setLanguage('de-DE');
      service.setLanguage('en');
      arrive('de-DE', 'Hallo');
      expect(service.activeLang()).toBe('en');
      expect(text()).toBe('Hello');
    });
  });
});
