import {CUSTOM_ELEMENTS_SCHEMA, signal, ɵresolveComponentResources} from '@angular/core';
import {HttpErrorResponse} from '@angular/common/http';
import {TestBed} from '@angular/core/testing';
import {TranslocoPipe, TranslocoService, TranslocoTestingModule} from '@jsverse/transloco';
import {of, throwError} from 'rxjs';
import {afterEach, beforeAll, describe, expect, it, vi} from 'vitest';
import en from '../../../../assets/i18n/en.json';
import {DefaultVoices, Voice, VoiceLive} from '../../../core/models/voice.model';
import {AdminModelsService} from '../../../core/services/admin-models.service';
import {AdminProvidersService} from '../../../core/services/admin-providers.service';
import {ApiService} from '../../../core/services/api.service';
import {DefaultVoicesComponent} from './default-voices.component';

const words = en.admin.providers.defaults.voices;
const model = (model_id: string, display_label: string, over: object = {}) =>
  ({model_id, display_label, capabilities: ['live_voice'], enabled: true, access: 'everyone', ...over});
const MODELS = [
  model('gpt-live-1.1', 'GPT-Live 1.1'), model('cascade-gpu', 'Kokoro on the GPU'), model('cascade-off', 'Switched off', {enabled: false}),
  model('cascade-few', 'For some people', {access: 'restricted'}), model('gemma-4-12b-it', 'Gemma 4', {capabilities: ['chat']}),
];
const voice = (id: string, display_name: string, is_global?: boolean): Voice => ({
  id, name: id, display_name, description: '', owner_id: 'u-1', manifest_uid: `m-${id}`, engine: null, is_global,
});
const VOICES = [voice('x-2', 'Workshop', true), voice('x-1', 'Front desk', true), voice('x-3', 'Night desk')];
const set = (over: object) => ({model: null, expert: null, name: null, problem: null, ...over});
const NOTHING: DefaultVoices = {live_voice: null, live_voice_fallback: null, backup_helped_7_days: 0};

describe('DefaultVoicesComponent', () => {
  beforeAll(() => ɵresolveComponentResources(() => Promise.resolve('')));
  afterEach(() => {
    vi.restoreAllMocks();
    TestBed.resetTestingModule();
  });

  function mount(voices: Partial<DefaultVoices> | null = {}, opts: {helm?: object; stored?: unknown; lives?: Record<string, VoiceLive>} = {}) {
    const admin = {
      getDefaultVoices: vi.fn().mockReturnValue(voices ? of({...NOTHING, ...voices}) : throwError(() => new Error('down'))),
      setDefault: vi.fn().mockReturnValue(of({})),
      helmManaged: signal(opts.helm ? {defaults: opts.helm} : null),
    };
    const api = {
      listVoices: vi.fn().mockReturnValue(opts.stored ?? of(VOICES)),
      getVoiceDetails: vi.fn((id: string) => of({uses: [], warnings: [], shared: true, owner: 'u-2', live: opts.lives?.[id] ?? null})),
    };
    TestBed.configureTestingModule({
      imports: [DefaultVoicesComponent, TranslocoTestingModule.forRoot({langs: {en}, translocoConfig: {availableLangs: ['en'], defaultLang: 'en'}})],
      providers: [
        {provide: AdminProvidersService, useValue: admin}, {provide: ApiService, useValue: api},
        {provide: AdminModelsService, useValue: {models: signal(MODELS)}},
      ],
    });
    TestBed.overrideComponent(DefaultVoicesComponent, {set: {imports: [TranslocoPipe], schemas: [CUSTOM_ELEMENTS_SCHEMA]}});
    TestBed.inject(TranslocoService).setTranslation(en, 'en');
    const fixture = TestBed.createComponent(DefaultVoicesComponent);
    fixture.detectChanges();
    const root = fixture.nativeElement as HTMLElement;
    const row = (kind: string) => root.querySelector(`[data-testid="${kind}"]`)!;
    const select = (kind: string) => row(kind).querySelector('app-select') as HTMLElement & {value: string; disabled: boolean};
    const choose = (kind: 'live_voice' | 'live_voice_fallback', value: string) => {
      const back = vi.fn();
      fixture.componentInstance.choose(kind, value, {value: {set: back}});
      fixture.detectChanges();
      return back;
    };
    const field = (kind: string) => row(kind).querySelector('app-form-field') as unknown as {label: string; error: string};
    const check = (kind: string) => row(kind).querySelector('app-voice-quick-check') as (HTMLElement & {live: VoiceLive; brief: boolean}) | null;
    return {admin, api, fixture, root, row, select, choose, field, check};
  }

  it('offers every voice under what it is, and a private one only to be seen', () => {
    const {select, field} = mount();
    expect([field('live_voice').label, field('live_voice_fallback').label]).toEqual(['Live voice', 'Backup live voice']);
    for (const kind of ['live_voice', 'live_voice_fallback']) {
      expect(Array.from(select(kind).querySelectorAll('optgroup')).map((group) => [
        group.label, Array.from(group.querySelectorAll('option')).map(({value, disabled, textContent}) => [value, textContent, disabled]),
      ])).toEqual([
        [words.group.shared, [['expert:x-1', 'Front desk', false], ['expert:x-2', 'Workshop', false]]],
        [words.group.installed, [['model:cascade-gpu', 'Kokoro on the GPU', false]]],
        [words.group.gptLive, [['model:gpt-live-1.1', 'GPT-Live 1.1', false]]],
        [words.group.private, [['expert:x-3', 'Night desk', true]]],
      ]);
      expect(select(kind).querySelector('option')!.textContent).toBe('None');
      expect(select(kind).value).toBe('');
    }
  });

  it('says how a voice that is not shared can stand here, and leads to it', () => {
    const {root} = mount();
    expect(root.querySelector('.private')!.textContent).toContain(words.private.how);
    expect(root.querySelector('.private summary')!.textContent).toContain("Voices that aren't shared: 1");
    const links = Array.from(root.querySelectorAll('.private a')) as (HTMLElement & {routerLink: unknown})[];
    expect(links.map((link) => [link.textContent, link.routerLink])).toEqual([['Night desk', ['/voice-pipelines', 'm-x-3']]]);
  });

  it('sends a model as a model, a stored voice as an expert, and nothing as an empty model', () => {
    const {admin, choose} = mount();
    choose('live_voice', 'model:gpt-live-1.1');
    choose('live_voice_fallback', 'expert:x-2');
    choose('live_voice_fallback', '');
    expect(admin.setDefault.mock.calls).toEqual([
      ['live_voice', {model: 'gpt-live-1.1'}], ['live_voice_fallback', {expert: 'x-2'}], ['live_voice_fallback', {model: ''}],
    ]);
    expect(admin.getDefaultVoices).toHaveBeenCalledTimes(4);
  });

  it('keeps an id with a colon in it whole', () => {
    const {admin, choose} = mount();
    choose('live_voice', 'model:house/voice:v2');
    expect(admin.setDefault).toHaveBeenCalledExactlyOnceWith('live_voice', {model: 'house/voice:v2'});
  });

  it("shows the server's reason at the row and puts the choice back", () => {
    const {admin, choose, field} = mount({live_voice: set({expert: 'x-1', name: 'Front desk'})});
    admin.setDefault.mockReturnValueOnce(throwError(() => new HttpErrorResponse({status: 400, error: {detail: "The voice 'Workshop' cannot speak."}})));
    expect(choose('live_voice', 'expert:x-2')).toHaveBeenCalledExactlyOnceWith('expert:x-1');
    expect(field('live_voice').error).toBe("The voice 'Workshop' cannot speak.");
    expect(field('live_voice_fallback').error).toBe('');
    choose('live_voice', 'model:cascade-gpu');
    expect(field('live_voice').error).toBe('');
  });

  it('asks before it overrides what Helm set', () => {
    const ask = vi.spyOn(window, 'confirm').mockReturnValue(false);
    const {admin, choose} = mount({live_voice: set({model: 'cascade-gpu', name: 'x'})}, {helm: {live_voice: {managed_by_helm: true, helm_drift: false}}});
    expect(choose('live_voice', 'expert:x-1')).toHaveBeenCalledExactlyOnceWith('model:cascade-gpu');
    expect(admin.setDefault).not.toHaveBeenCalled();
    ask.mockReturnValue(true);
    choose('live_voice', 'expert:x-1');
    expect(admin.setDefault).toHaveBeenCalledOnce();
  });

  it('shows a set voice that cannot speak anymore, with the reason, not "None"', () => {
    const {row, select} = mount({
      live_voice: set({model: 'cascade-off', name: 'Switched off', problem: 'its model is switched off'}),
      live_voice_fallback: {...set({expert: 'x-3', name: 'Night desk', problem: 'it is not shared'}), lines: []},
    });
    expect(select('live_voice').value).toBe('model:cascade-off');
    expect(select('live_voice').querySelector('option[value="model:cascade-off"]')!.textContent).toBe("Switched off (can't be chosen anymore)");
    expect(row('live_voice').querySelector('.bad')!.textContent).toContain('its model is switched off');
    const gone = select('live_voice_fallback').querySelectorAll<HTMLOptionElement>('option[value="expert:x-3"]');
    expect(Array.from(gone).map(({disabled}) => disabled)).toEqual([false, true]);
    expect(row('live_voice_fallback').querySelector('.lines')!.textContent).toContain(words.lines.nowhere);
  });

  it('puts the lines the backup cannot help first, each reason once', () => {
    const line = (id: string, name: string, helps: string, problem: string | null) => ({id, name, helps, problem});
    const {row} = mount({live_voice_fallback: {
      ...set({model: 'gpt-live-1.1', name: 'GPT-Live 1.1'}),
      lines: [
        line('l-1', 'Front desk', 'always', null), line('l-2', 'Night line', 'start', null), line('l-3', 'Bookings', 'never', 'Talks there speak with it already.'),
        line('l-4', 'Workshop', 'never', 'Its model is switched off.'), line('l-5', 'Kitchen', 'never', 'Talks there speak with it already.'),
      ] as never,
    }});
    const shown = Array.from(row('live_voice_fallback').querySelectorAll('.line')).map((part) => [
      part.getAttribute('data-helps'), part.querySelector('.names')!.textContent, part.querySelector('.why')?.textContent?.trim() ?? null,
    ]);
    expect(shown).toEqual([
      ['never', 'Bookings, Kitchen', 'Talks there speak with it already.'], ['never', 'Workshop', 'Its model is switched off.'],
      ['start', 'Night line', words.lines.startWhy], ['always', 'Front desk', null],
    ]);
    expect(row('live_voice_fallback').querySelector('.duty')!.textContent).toBe(words.duty);
  });

  it('warns when both are the same voice', () => {
    const both = (primary: object, backup: object) => {
      const {root} = mount({live_voice: set(primary), live_voice_fallback: {...set(backup), lines: []}});
      const warned = !!root.querySelector('[data-testid="same-voice"]');
      TestBed.resetTestingModule();
      return warned;
    };
    expect(both({expert: 'x-1'}, {expert: 'x-1'})).toBe(true);
    expect(both({expert: 'x-1'}, {expert: 'x-2'})).toBe(false);
    expect(both({model: 'x-1'}, {expert: 'x-1'})).toBe(false);
  });

  it('tells under the first voice how often the backup had to go on, and nothing at zero', () => {
    expect(mount({backup_helped_7_days: 37}).row('live_voice').querySelector('[data-testid="backup-helped"]')!.textContent).toContain('37');
    TestBed.resetTestingModule();
    expect(mount().root.querySelector('[data-testid="backup-helped"]')).toBeNull();
  });

  const DESK: VoiceLive = {engine: {model: 'cascade-cpu'}, prompt: 'Speak calmly.'};
  it('checks what stands in each row: an installed voice by its name, a stored one as it is stored', () => {
    const {api, check} = mount({
      live_voice: set({model: 'cascade-gpu', name: 'x'}), live_voice_fallback: {...set({expert: 'x-2', name: 'Workshop'}), lines: []},
    }, {lives: {'x-2': DESK}});
    expect(check('live_voice')!.live).toEqual({engine: {model: 'cascade-gpu'}});
    expect(check('live_voice_fallback')!.live).toEqual(DESK);
    expect([check('live_voice')!.brief, check('live_voice')!.getAttribute('aria-label')]).toEqual([true, 'Live voice']);
    expect(check('live_voice_fallback')!.getAttribute('aria-label')).toBe('Backup live voice');
    expect(api.getVoiceDetails.mock.calls).toEqual([['x-2']]);
  });

  it('reads a voice once that stands in both rows', () => {
    const both = set({expert: 'x-2', name: 'Workshop'});
    const {api, check} = mount({live_voice: both, live_voice_fallback: {...both, lines: []}}, {lives: {'x-2': DESK}});
    expect(api.getVoiceDetails).toHaveBeenCalledExactlyOnceWith('x-2');
    expect([check('live_voice')!.live, check('live_voice_fallback')!.live]).toEqual([DESK, DESK]);
  });

  it('checks nothing where nobody is set, or where it is known already that it cannot speak', () => {
    const {check} = mount({live_voice_fallback: {...set({expert: 'x-2', name: 'Workshop', problem: 'it is not shared'}), lines: []}}, {lives: {'x-2': DESK}});
    expect([check('live_voice'), check('live_voice_fallback')]).toEqual([null, null]);
  });

  it('gives another choice a check of its own, and leaves that of the other row alone', () => {
    const voices = {live_voice: set({model: 'cascade-gpu', name: 'x'}), live_voice_fallback: {...set({expert: 'x-2', name: 'Workshop'}), lines: []}};
    const {admin, check, choose} = mount(voices, {lives: {'x-2': DESK, 'x-1': {engine: {model: 'cascade-lobby'}}}});
    const [first, backup] = [check('live_voice'), check('live_voice_fallback')];
    admin.getDefaultVoices.mockReturnValue(of({...NOTHING, ...voices, live_voice: set({expert: 'x-1', name: 'Front desk'})}));
    choose('live_voice', 'expert:x-1');
    expect(check('live_voice')!.live).toEqual({engine: {model: 'cascade-lobby'}});
    expect(check('live_voice')).not.toBe(first);
    expect(check('live_voice_fallback')).toBe(backup);
  });

  it('says it when a stored voice could not be read, and reads it again', () => {
    const {api, check, fixture, root} = mount({live_voice: set({expert: 'x-1', name: 'Front desk'})}, {lives: {'x-1': DESK}});
    api.getVoiceDetails.mockReturnValueOnce(throwError(() => new Error('down')));
    fixture.componentInstance['read']();
    fixture.detectChanges();
    expect(root.querySelector('[role="alert"]')!.textContent).toContain(words.failed);
    fixture.componentInstance['read']();
    fixture.detectChanges();
    expect(root.querySelector('[role="alert"]')).toBeNull();
    expect(check('live_voice')!.live).toEqual(DESK);
  });

  it('says when it could not read them, sets nothing meanwhile, and reads both again', () => {
    const {admin, api, fixture, root, select} = mount(null, {stored: throwError(() => new Error('down'))});
    expect(root.querySelector('[role="alert"]')!.textContent).toContain(words.failed);
    expect(select('live_voice').disabled).toBe(true);
    admin.getDefaultVoices.mockReturnValue(of(NOTHING));
    const again = () => {
      root.querySelector('app-button')!.dispatchEvent(new CustomEvent('clicked'));
      fixture.detectChanges();
    };
    again();
    // The stored voices are still missing: that must not look complete.
    expect(root.querySelector('[role="alert"]')).not.toBeNull();
    api.listVoices.mockReturnValue(of(VOICES));
    again();
    expect(root.querySelector('[role="alert"]')).toBeNull();
    expect(select('live_voice').disabled).toBe(false);
  });
});
