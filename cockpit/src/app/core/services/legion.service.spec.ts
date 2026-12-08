import {afterEach, beforeEach, describe, expect, it, vi} from 'vitest';
import {EnvironmentInjector, createEnvironmentInjector, signal} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {HttpClient, HttpErrorResponse, HttpParams} from '@angular/common/http';
import {Observable, Subject, of, throwError} from 'rxjs';
import fixture from '../models/fixtures/legion.json';
import type {LegionRead} from '../models/legion.model';
import type {UserSettings} from '../models/api.model';
import type {PreferencesLoad} from '../util/legion-switch';
import {LEGION_VIEW_MIRROR_KEY} from '../util/legion-switch';
import {FULL_LEGION_READ, LANDING_LEGION_READ, LEGION_JITTER_MS, LEGION_REFRESH_MS, LegionService} from './legion.service';
import {TranslocoService} from '@jsverse/transloco';
import {SettingsService} from './settings.service';
import {UserService} from './user.service';
import {ViewModeService, type ViewMode} from './view-mode.service';

/**
 * Polling with fake timers and `visibilitychange`, in the style of
 * notification.service.spec.ts; effects flush through `TestBed.tick()` as in
 * view-mode.service.spec.ts. The read is the committed wire fixture.
 */

const READ = fixture as unknown as LegionRead;
const ONE_TICK = LEGION_REFRESH_MS + LEGION_JITTER_MS;

let visibility: DocumentVisibilityState = 'visible';

function setVisibility(state: DocumentVisibilityState): void {
  visibility = state;
  document.dispatchEvent(new Event('visibilitychange'));
}

/** The signed-in user (their personal project, if any) and the label's language. */
function people(ownDefaultProjectId: string | null = null) {
  return [
    {provide: UserService, useValue: {currentUser: signal(ownDefaultProjectId ? {default_project_id: ownDefaultProjectId} : null)}},
    {provide: TranslocoService, useValue: {translate: (key: string) => (key === 'projects.personalName' ? 'Personal project' : key)}},
  ];
}

function harness(opts: {load?: PreferencesLoad; prefs?: UserSettings; answer?: () => Observable<unknown>; ownDefault?: string} = {}) {
  const http = {get: vi.fn((_url: string, _options?: {params?: HttpParams}) => (opts.answer ?? (() => of(READ)))())};
  const settings = {
    preferences: signal<UserSettings>(opts.prefs ?? {}),
    preferencesLoad: signal<PreferencesLoad>(opts.load ?? 'answered'),
  };
  const viewMode = {effectiveMode: signal<ViewMode>('all')};
  TestBed.configureTestingModule({
    providers: [
      LegionService,
      {provide: HttpClient, useValue: http},
      {provide: SettingsService, useValue: settings},
      {provide: ViewModeService, useValue: viewMode},
      ...people(opts.ownDefault),
    ],
  });
  const service = TestBed.inject(LegionService);
  return {service, http, settings, viewMode};
}

describe('LegionService', () => {
  beforeEach(() => {
    vi.useFakeTimers();
    visibility = 'visible';
    Object.defineProperty(document, 'visibilityState', {configurable: true, get: () => visibility});
    localStorage.removeItem(LEGION_VIEW_MIRROR_KEY);
    TestBed.resetTestingModule();
  });

  afterEach(() => {
    TestBed.resetTestingModule();
    vi.useRealTimers();
    localStorage.removeItem(LEGION_VIEW_MIRROR_KEY);
    visibility = 'visible';
  });

  it('reads once on start with the landing parameters and holds the fixture', () => {
    const {service, http} = harness();
    expect(http.get).not.toHaveBeenCalled();

    service.start(LANDING_LEGION_READ);
    TestBed.tick();

    expect(http.get).toHaveBeenCalledTimes(1);
    const [url, options] = http.get.mock.calls[0];
    expect(url).toMatch(/\/me\/legion$/);
    expect(options?.params?.get('frames')).toBe('9');
    expect(options?.params?.get('dots')).toBe('9');
    expect(options?.params?.has('project')).toBe(false);
    expect(service.status()).toBe('ready');
    expect(service.read()).toEqual(READ);
  });

  it('sends no view-as override of its own: the interceptor carries the admin switch', () => {
    const {service, http} = harness();
    service.start(LANDING_LEGION_READ);
    TestBed.tick();
    const options = http.get.mock.calls[0][1] as Record<string, unknown>;
    expect(Object.keys(options)).toEqual(['params']);
  });

  it('reads again every 60 s plus jitter while the tab is visible', async () => {
    const {service, http} = harness();
    service.start(LANDING_LEGION_READ);
    TestBed.tick();

    await vi.advanceTimersByTimeAsync(LEGION_REFRESH_MS - 1);
    expect(http.get).toHaveBeenCalledTimes(1);
    await vi.advanceTimersByTimeAsync(LEGION_JITTER_MS + 1);
    expect(http.get).toHaveBeenCalledTimes(2);
    await vi.advanceTimersByTimeAsync(ONE_TICK);
    expect(http.get).toHaveBeenCalledTimes(3);
  });

  it('reads nothing while the tab is hidden, and once at once when it shows again', async () => {
    const {service, http} = harness();
    service.start(LANDING_LEGION_READ);
    TestBed.tick();
    expect(http.get).toHaveBeenCalledTimes(1);

    setVisibility('hidden');
    await vi.advanceTimersByTimeAsync(ONE_TICK * 5);
    expect(http.get).toHaveBeenCalledTimes(1);

    setVisibility('visible');
    expect(http.get).toHaveBeenCalledTimes(2);
    await vi.advanceTimersByTimeAsync(ONE_TICK);
    expect(http.get).toHaveBeenCalledTimes(3);
  });

  it('does not start a read in a hidden tab', async () => {
    visibility = 'hidden';
    const {service, http} = harness();
    service.start(LANDING_LEGION_READ);
    TestBed.tick();
    await vi.advanceTimersByTimeAsync(ONE_TICK * 3);
    expect(http.get).not.toHaveBeenCalled();

    setVisibility('visible');
    expect(http.get).toHaveBeenCalledTimes(1);
  });

  it('reads again at once when the admin view mode changes', () => {
    const {service, http, viewMode} = harness();
    service.start(LANDING_LEGION_READ);
    TestBed.tick();
    expect(http.get).toHaveBeenCalledTimes(1);

    viewMode.effectiveMode.set('me');
    TestBed.tick();
    expect(http.get).toHaveBeenCalledTimes(2);

    // The same mode again is no change.
    viewMode.effectiveMode.set('me');
    TestBed.tick();
    expect(http.get).toHaveBeenCalledTimes(2);
  });

  it('drops an answer that a newer read overtook', () => {
    const slow = new Subject<unknown>();
    let calls = 0;
    const {service, viewMode} = harness({answer: () => (++calls === 1 ? slow : of({...READ, view: 'mine'}))});
    service.start(LANDING_LEGION_READ);
    TestBed.tick();
    viewMode.effectiveMode.set('me');
    TestBed.tick();
    expect(service.read()?.view).toBe('mine');

    slow.next(READ);
    expect(service.read()?.view).toBe('mine');
  });

  it('makes no read while the switch is off, from the account or from the mirror', async () => {
    const off = harness({load: 'answered', prefs: {legion_view: false}});
    off.service.start(LANDING_LEGION_READ);
    TestBed.tick();
    await vi.advanceTimersByTimeAsync(ONE_TICK * 3);
    expect(off.http.get).not.toHaveBeenCalled();
    expect(off.service.switchDecision()).toBe('off');
    expect(off.service.showStarterPrompts()).toBe(true);
    expect(off.service.status()).toBe('idle');

    TestBed.resetTestingModule();
    localStorage.setItem(LEGION_VIEW_MIRROR_KEY, 'false');
    const mirrored = harness({load: 'pending'});
    mirrored.service.start(LANDING_LEGION_READ);
    TestBed.tick();
    expect(mirrored.http.get).not.toHaveBeenCalled();
    expect(mirrored.service.showStarterPrompts()).toBe(true);
  });

  it('waits for the account on a first visit, then reads once it answers', () => {
    const {service, http, settings} = harness({load: 'pending'});
    service.start(LANDING_LEGION_READ);
    TestBed.tick();
    expect(service.switchDecision()).toBe('wait');
    expect(http.get).not.toHaveBeenCalled();
    expect(service.showStarterPrompts()).toBe(false);

    settings.preferencesLoad.set('answered');
    TestBed.tick();
    expect(http.get).toHaveBeenCalledTimes(1);
  });

  it('stops and forgets the read when the user switches the legion off', async () => {
    const {service, http, settings} = harness();
    service.start(LANDING_LEGION_READ);
    TestBed.tick();
    expect(service.read()).not.toBeNull();

    settings.preferences.set({legion_view: false});
    TestBed.tick();
    expect(service.read()).toBeNull();
    expect(service.status()).toBe('idle');
    await vi.advanceTimersByTimeAsync(ONE_TICK * 3);
    expect(http.get).toHaveBeenCalledTimes(1);
  });

  it('ignores the switch for the full view', () => {
    const {service, http} = harness({load: 'answered', prefs: {legion_view: false}});
    service.start(FULL_LEGION_READ);
    TestBed.tick();
    expect(http.get).toHaveBeenCalledTimes(1);
    const options = http.get.mock.calls[0][1];
    expect(options?.params?.has('frames')).toBe(false);
    expect(options?.params?.get('dots')).toBe('13');
  });

  it('stops polling when its consumer is destroyed', async () => {
    const http = {get: vi.fn(() => of(READ))};
    TestBed.configureTestingModule({
      providers: [
        {provide: HttpClient, useValue: http},
        {provide: SettingsService, useValue: {preferences: signal<UserSettings>({}), preferencesLoad: signal<PreferencesLoad>('answered')}},
        {provide: ViewModeService, useValue: {effectiveMode: signal<ViewMode>('all')}},
        ...people(),
      ],
    });
    // The consumer's own injector, as a component's `providers` gives it.
    const consumer = createEnvironmentInjector([LegionService], TestBed.inject(EnvironmentInjector));
    const service = consumer.get(LegionService);
    service.start(LANDING_LEGION_READ);
    TestBed.tick();
    expect(http.get).toHaveBeenCalledTimes(1);

    consumer.destroy();
    await vi.advanceTimersByTimeAsync(ONE_TICK * 3);
    setVisibility('hidden');
    setVisibility('visible');
    expect(http.get).toHaveBeenCalledTimes(1);
  });

  it('treats a 404 as an old server: starter prompts, and no more reads', async () => {
    const {service, http} = harness({answer: () => throwError(() => new HttpErrorResponse({status: 404}))});
    service.start(LANDING_LEGION_READ);
    TestBed.tick();
    expect(service.status()).toBe('old-server');
    expect(service.read()).toBeNull();
    expect(service.showStarterPrompts()).toBe(true);

    await vi.advanceTimersByTimeAsync(ONE_TICK * 3);
    setVisibility('hidden');
    setVisibility('visible');
    expect(http.get).toHaveBeenCalledTimes(1);
  });

  it('hides the legion when the answer is an HTML page, and keeps trying', async () => {
    let html = true;
    const {service, http} = harness({
      answer: () =>
        html
          ? // HttpClient's own failure for a 200 that is not JSON (k3d's /api during a restart).
            throwError(() => new HttpErrorResponse({status: 200, statusText: 'OK', error: {error: new SyntaxError('Unexpected token <'), text: '<!doctype html>'}}))
          : of(READ),
    });
    service.start(LANDING_LEGION_READ);
    TestBed.tick();
    expect(service.status()).toBe('failed');
    expect(service.read()).toBeNull();
    expect(service.showStarterPrompts()).toBe(false);

    html = false;
    await vi.advanceTimersByTimeAsync(ONE_TICK);
    expect(http.get).toHaveBeenCalledTimes(2);
    expect(service.status()).toBe('ready');
  });

  it('counts a JSON body that is not the read as a failure, never as an empty legion', () => {
    const {service} = harness({answer: () => of({detail: 'Not Found'})});
    service.start(LANDING_LEGION_READ);
    TestBed.tick();
    expect(service.status()).toBe('failed');
    expect(service.read()).toBeNull();
  });

  it.each([
    ['a 503', () => throwError(() => new HttpErrorResponse({status: 503}))],
    ['a network error', () => throwError(() => new HttpErrorResponse({status: 0}))],
    ['an HTML page', () => throwError(() => new HttpErrorResponse({status: 200, error: {error: new SyntaxError('<'), text: '<html>'}}))],
    ['JSON that is not the read', () => of({detail: 'Bad Gateway'})],
  ])('keeps the last good read through a refresh that fails with %s, and the next tick retries', async (_name, failure) => {
    let fail = false;
    const later: LegionRead = {...READ, generated_at: '2026-12-03T08:02:00Z'};
    let good = READ;
    const {service, http} = harness({answer: () => (fail ? failure() : of(good))});
    service.start(LANDING_LEGION_READ);
    TestBed.tick();
    expect(service.read()).toEqual(READ);

    fail = true;
    await vi.advanceTimersByTimeAsync(ONE_TICK);
    expect(http.get).toHaveBeenCalledTimes(2);
    expect(service.status()).toBe('ready');
    expect(service.read()).toEqual(READ);
    expect(service.showStarterPrompts()).toBe(false);

    fail = false;
    good = later;
    await vi.advanceTimersByTimeAsync(ONE_TICK);
    expect(http.get).toHaveBeenCalledTimes(3);
    expect(service.read()).toEqual(later);
  });

  it('hides the legion when the first read fails: there is no good read to keep', () => {
    const {service} = harness({answer: () => throwError(() => new HttpErrorResponse({status: 503}))});
    service.start(LANDING_LEGION_READ);
    TestBed.tick();
    expect(service.status()).toBe('failed');
    expect(service.read()).toBeNull();
    expect(service.showStarterPrompts()).toBe(false);
  });

  it('turns to the starter prompts on a 404 after a good read (the server was rolled back)', async () => {
    let rolledBack = false;
    const {service, http} = harness({
      answer: () => (rolledBack ? throwError(() => new HttpErrorResponse({status: 404})) : of(READ)),
    });
    service.start(LANDING_LEGION_READ);
    TestBed.tick();
    expect(service.read()).not.toBeNull();

    rolledBack = true;
    await vi.advanceTimersByTimeAsync(ONE_TICK);
    expect(service.status()).toBe('old-server');
    expect(service.read()).toBeNull();
    expect(service.showStarterPrompts()).toBe(true);
    await vi.advanceTimersByTimeAsync(ONE_TICK * 3);
    expect(http.get).toHaveBeenCalledTimes(2);
  });

  it('stays on the starter prompts when the switch goes off and on again after a 404', async () => {
    const {service, http, settings} = harness({answer: () => throwError(() => new HttpErrorResponse({status: 404}))});
    service.start(LANDING_LEGION_READ);
    TestBed.tick();
    expect(service.status()).toBe('old-server');

    settings.preferences.set({legion_view: false});
    TestBed.tick();
    expect(service.showStarterPrompts()).toBe(true);

    settings.preferences.set({legion_view: true});
    TestBed.tick();
    expect(service.switchDecision()).toBe('on');
    expect(service.status()).toBe('old-server');
    expect(service.showStarterPrompts()).toBe(true);
    await vi.advanceTimersByTimeAsync(ONE_TICK * 2);
    expect(http.get).toHaveBeenCalledTimes(1);
  });

  it('reads one frame once for a list, without polling', async () => {
    const {service, http} = harness();
    const seen: LegionRead[] = [];
    service.get({project: 'none', dots: 200}).subscribe((read) => seen.push(read));
    expect(seen).toHaveLength(1);
    const options = http.get.mock.calls[0][1];
    expect(options?.params?.get('project')).toBe('none');
    expect(options?.params?.get('dots')).toBe('200');
    await vi.advanceTimersByTimeAsync(ONE_TICK * 2);
    expect(http.get).toHaveBeenCalledTimes(1);
  });

  describe('the caller\'s own personal project', () => {
    const ADA = '22222222-2222-4222-8222-000000000005';
    const PLATFORM = '22222222-2222-4222-8222-000000000001';
    const names = (read: LegionRead | null) => read?.centuries.map((c) => c.project_name);

    it('reads "Personal project" under its generated name; another user\'s keeps its name', () => {
      const {service} = harness({ownDefault: ADA});
      service.start(LANDING_LEGION_READ);
      TestBed.tick();
      expect(names(service.read())).toEqual(['Research', 'Ops', 'Platform', 'Personal project', null, "Bob's Project"]);
      expect(READ.centuries[3].project_name).toBe("Ada's Project");
    });

    it('is named so in a frame\'s own list too', () => {
      const {service} = harness({ownDefault: ADA.toUpperCase()});
      const seen: LegionRead[] = [];
      service.get({project: ADA, dots: 200}).subscribe((read) => seen.push(read));
      expect(names(seen[0])).toContain('Personal project');
    });

    it('keeps a name its owner chose', () => {
      const {service} = harness({ownDefault: PLATFORM});
      service.start(LANDING_LEGION_READ);
      TestBed.tick();
      expect(names(service.read())).toEqual(names(READ));
    });
  });
});
