import {TestBed} from '@angular/core/testing';
import {provideHttpClient} from '@angular/common/http';
import {HttpTestingController, provideHttpClientTesting} from '@angular/common/http/testing';
import {afterEach, beforeEach, describe, expect, it} from 'vitest';

import {SettingsService} from './settings.service';
import {environment} from '../environment';
import {LEGION_VIEW_MIRROR_KEY} from '../util/legion-switch';

/**
 * The legion switch's half of `SettingsService`
 * (legion_view_on_the_new_chat_landing.md § The switch): `preferencesLoaded`
 * tells the landing the account has answered (or failed), and the
 * localStorage mirror follows the account so the next first paint can decide.
 */
describe('SettingsService — the legion switch', () => {
  const url = `${environment.apiUrl}/settings/preferences`;
  let service: SettingsService;
  let http: HttpTestingController;

  beforeEach(() => {
    localStorage.clear();
    TestBed.resetTestingModule();
    TestBed.configureTestingModule({
      providers: [provideHttpClient(), provideHttpClientTesting()],
    });
    service = TestBed.inject(SettingsService);
    http = TestBed.inject(HttpTestingController);
  });

  afterEach(() => {
    http.verify();
    localStorage.clear();
  });

  const mirror = () => localStorage.getItem(LEGION_VIEW_MIRROR_KEY);

  it('is not loaded until the first answer, then mirrors the account', () => {
    expect(service.preferencesLoaded()).toBe(false);
    expect(service.preferencesLoad()).toBe('pending');
    service.loadPreferences();
    expect(service.preferencesLoaded()).toBe(false);

    http.expectOne(url).flush({legion_view: false, _resolved: {}, _unavailable: {}});

    expect(service.preferencesLoaded()).toBe(true);
    expect(service.preferencesLoad()).toBe('answered');
    expect(service.preferences().legion_view).toBe(false);
    expect(mirror()).toBe('false');
  });

  it('mirrors an absent key as on, over an old off', () => {
    localStorage.setItem(LEGION_VIEW_MIRROR_KEY, 'false');
    service.loadPreferences();
    http.expectOne(url).flush({language: 'en'});

    expect(service.preferencesLoad()).toBe('answered');
    expect(mirror()).toBe('true');
  });

  it('counts a failed load as loaded but failed, and leaves the mirror as it was', () => {
    localStorage.setItem(LEGION_VIEW_MIRROR_KEY, 'false');
    service.loadPreferences();
    http.expectOne(url).flush('down', {status: 503, statusText: 'Service Unavailable'});

    expect(service.preferencesLoaded()).toBe(true);
    expect(service.preferencesLoad()).toBe('failed');
    expect(service.preferences()).toEqual({});
    expect(mirror()).toBe('false');
  });

  it('writes no mirror on a failed first load', () => {
    service.loadPreferences();
    http.expectOne(url).error(new ProgressEvent('error'));

    expect(service.preferencesLoad()).toBe('failed');
    expect(mirror()).toBeNull();
  });

  it('reports the latest load: a failed reload after an answer is failed, a later answer answered', () => {
    service.loadPreferences();
    http.expectOne(url).flush({legion_view: false});
    expect(service.preferencesLoad()).toBe('answered');

    service.loadPreferences();
    http.expectOne(url).flush('down', {status: 502, statusText: 'Bad Gateway'});
    expect(service.preferencesLoad()).toBe('failed');
    expect(service.preferencesLoaded()).toBe(true);
    // The answer before the failure still holds on this device.
    expect(mirror()).toBe('false');

    service.loadPreferences();
    http.expectOne(url).flush({});
    expect(service.preferencesLoad()).toBe('answered');
    expect(mirror()).toBe('true');
  });

  it('flips the switch at once, saves it, and reloads the account', () => {
    service.loadPreferences();
    http.expectOne(url).flush({language: 'en'});

    let answered = false;
    service.setLegionView(false).subscribe(() => (answered = true));
    // The switch and the mirror follow before the server answers.
    expect(service.preferences().legion_view).toBe(false);
    expect(service.preferences().language).toBe('en');
    expect(mirror()).toBe('false');

    const patch = http.expectOne((r) => r.method === 'PATCH' && r.url === url);
    expect(patch.request.body).toEqual({legion_view: false});
    patch.flush({status: 'updated'});
    expect(answered).toBe(true);

    http.expectOne((r) => r.method === 'GET' && r.url === url).flush({language: 'en', legion_view: false});
    expect(mirror()).toBe('false');
  });

  it('puts the switch and the mirror back when the save is refused', () => {
    localStorage.setItem(LEGION_VIEW_MIRROR_KEY, 'true');
    service.loadPreferences();
    http.expectOne(url).flush({legion_view: true});

    let failed = false;
    service.setLegionView(false).subscribe({error: () => (failed = true)});
    expect(service.preferences().legion_view).toBe(false);

    http
      .expectOne((r) => r.method === 'PATCH')
      .flush({detail: 'nope'}, {status: 500, statusText: 'Server Error'});

    expect(failed).toBe(true);
    expect(service.preferences().legion_view).toBe(true);
    expect(mirror()).toBe('true');
  });

  it('does nothing until subscribed', () => {
    const save = service.setLegionView(false);
    expect(service.preferences().legion_view).toBeUndefined();
    expect(mirror()).toBeNull();
    http.expectNone((r) => r.method === 'PATCH');
    save.subscribe();
    http.expectOne((r) => r.method === 'PATCH').flush({status: 'updated'});
    http.expectOne((r) => r.method === 'GET').flush({legion_view: false});
  });
});

describe('SettingsService — the time zone', () => {
  const url = `${environment.apiUrl}/settings/preferences`;
  const here = Intl.DateTimeFormat().resolvedOptions().timeZone;
  let service: SettingsService;
  let http: HttpTestingController;

  beforeEach(() => {
    TestBed.resetTestingModule();
    TestBed.configureTestingModule({providers: [provideHttpClient(), provideHttpClientTesting()]});
    service = TestBed.inject(SettingsService);
    http = TestBed.inject(HttpTestingController);
  });
  afterEach(() => http.verify());

  it("fills an account without one from the browser, at start-up only", () => {
    expect(service.timezone()).toBe(here);
    service.loadPreferences({fillTimezone: true});
    http.expectOne(url).flush({language: 'en'});
    const saved = http.expectOne({url, method: 'PATCH'});
    expect(saved.request.body).toEqual({timezone: here});
    saved.flush({status: 'ok'});
    expect(service.preferences()).toEqual({language: 'en', timezone: here});
    service.loadPreferences();
    http.expectOne(url).flush({});
  });

  it('leaves the one a person has', () => {
    service.loadPreferences({fillTimezone: true});
    http.expectOne(url).flush({timezone: 'Asia/Tokyo'});
    expect(service.timezone()).toBe('Asia/Tokyo');
  });
});
