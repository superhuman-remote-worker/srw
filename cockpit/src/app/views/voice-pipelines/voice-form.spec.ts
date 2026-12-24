/** The parts of the form of a voice of three models, with an answer of the real route. */
import {CUSTOM_ELEMENTS_SCHEMA, Type, signal, ɵresolveComponentResources} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {TranslocoPipe, TranslocoService, TranslocoTestingModule} from '@jsverse/transloco';
import {Subject, of} from 'rxjs';
import {afterEach, beforeAll, describe, expect, it, vi} from 'vitest';
import de from '../../../assets/i18n/de-DE.json';
import en from '../../../assets/i18n/en.json';
import fixture from '../../core/models/fixtures/voice-models.json';
import {VoiceChoices} from '../../core/models/voice.model';
import {ApiService} from '../../core/services/api.service';
import {VoicePickerComponent} from './voice-picker.component';
import {VoiceSettingComponent} from './voice-setting.component';
import {VoiceStageComponent} from './voice-stage.component';
import {VoiceDraft, modelOf, stageSettings, talkSettings} from './voice-stages';
import {VoiceStagesComponent} from './voice-stages.component';

const words = en.voicePipelines;
const CHOICES = fixture as unknown as VoiceChoices;
const DRAFT: VoiceDraft = {
  language: 'en', stt: {model: 'faster-whisper-large-v3-turbo'}, llm: {model: 'gemma-4-12b-it', temperature: 0.9, top_k: 11},
  tts: {model: 'eleven_multilingual_v2', voice: 'v-41', voice_label: 'Alma'},
};

beforeAll(() => ɵresolveComponentResources(() => Promise.resolve('')));
afterEach(() => TestBed.resetTestingModule());

function mount<T>(type: Type<T>, inputs: Record<string, unknown>, lang = 'en', api: object = {}) {
  TestBed.configureTestingModule({
    imports: [type, TranslocoTestingModule.forRoot({
      langs: {}, translocoConfig: {availableLangs: ['en', 'de-DE'], defaultLang: lang, reRenderOnLangChange: true},
    })],
    providers: [{provide: ApiService, useValue: api}],
  });
  TestBed.overrideComponent(type, {set: {imports: [TranslocoPipe], schemas: [CUSTOM_ELEMENTS_SCHEMA]}});
  const transloco = TestBed.inject(TranslocoService);
  transloco.setTranslation(en, 'en');
  transloco.setTranslation(de, 'de-DE');
  transloco.setActiveLang(lang);
  const made = TestBed.createComponent(type);
  const given = Object.fromEntries(Object.entries(inputs).map(([name, value]) => [name, signal(value)]));
  for (const [name, value] of Object.entries(given)) Object.defineProperty(made.componentInstance, name, {value});
  const events: Record<string, unknown[]> = {};
  for (const name of ['changed', 'modelChanged', 'undone']) {
    const output = (made.componentInstance as Record<string, {subscribe?(take: (value: unknown) => void): void} | undefined>)[name];
    events[name] = [];
    output?.subscribe?.((value) => events[name].push(value));
  }
  made.detectChanges();
  const root = made.nativeElement as HTMLElement;
  return {
    root, events, given, detect: () => made.detectChanges(),
    prop: (selector: string, name: string) => (root.querySelector(selector) as unknown as Record<string, unknown> | null)?.[name],
    options: (select = root.querySelector('app-select')) => [...(select?.querySelectorAll('option') ?? [])]
      .map((option) => option.textContent!.trim() + (option.disabled ? ' [off]' : '')),
    fire: (selector: string, event: string, detail?: unknown) => {
      // An element that is no component here gets the event itself where the template reads `$event`.
      root.querySelector(selector)!.dispatchEvent(Object.assign(new CustomEvent(event), {detail}));
      made.detectChanges();
    },
    inner: made.componentInstance as unknown as Record<string, (...args: unknown[]) => unknown>,
  };
}

describe('VoiceSettingComponent', () => {
  const all = [...(['stt', 'llm', 'tts'] as const).flatMap((stage) => stageSettings(CHOICES, stage, DRAFT)), ...talkSettings(CHOICES)];
  const draw = (path: string, value?: unknown, counts?: unknown, more: object = {}, lang?: string) =>
    mount(VoiceSettingComponent, {setting: all.find((each) => each.path === path), value, counts, ...more}, lang);

  it('says that nothing is set, and what counts then', () => {
    const {prop} = draw('llm.temperature', undefined, 0.3);
    expect(prop('app-input', 'value')).toBe('');
    expect(prop('app-input', 'placeholder')).toBe('Not set (0.3)');
    expect(prop('app-form-field', 'label')).toBe('Temperature');
    expect(prop('app-form-field', 'hint')).toBe('Low: steady. High: more varied. From 0 to 2.');
  });

  it("keeps the schema's English words for a setting it has none for", () => {
    const setting = all.find((each) => each.path === 'failed_turn')!;
    expect(setting.node.description).toBeTruthy();
    expect(mount(VoiceSettingComponent, {setting}, 'de-DE').prop('app-form-field', 'hint')).toBe('');
    TestBed.resetTestingModule();
    const newer = mount(VoiceSettingComponent, {setting: {...setting, texts: 'talk.newer'}}, 'de-DE');
    expect(newer.prop('app-form-field', 'hint')).toBe(setting.node.description);
  });

  it('invents nothing where it does not know what counts', () => {
    expect(draw('tts.settings.speed').prop('app-input', 'placeholder')).toBe('Not set');
  });

  it("writes numbers and names in the person's language", () => {
    const {prop} = draw('tts.settings.speed', 9, 0.95, {}, 'de-DE');
    expect(prop('app-input', 'placeholder')).toBe('Nicht gesetzt (0,95)');
    expect(prop('app-form-field', 'error')).toBe('Von 0,7 bis 1,2.');
    expect(prop('app-input', 'invalid')).toBe(true);
  });

  it("shows the server's words before its own", () => {
    expect(draw('tts.settings.speed', 9, undefined, {error: 'no such speed'}).prop('app-form-field', 'error')).toBe('no such speed');
  });

  it('keeps a number as it is typed', () => {
    const {inner, given, prop, detect, events} = draw('llm.temperature');
    inner['type']('0.');
    given['value'].set(0);
    detect();
    expect(events['changed']).toEqual([0]);
    expect(prop('app-input', 'value')).toBe('0.');
    // Another value than what is typed there: from Undo, or a copy.
    given['value'].set(0.7);
    detect();
    expect(prop('app-input', 'value')).toBe('0.7');
    inner['type'](' ');
    expect(events['changed']).toEqual([0, undefined]);
  });

  it('gives a switch three answers', () => {
    const {options, inner, events} = draw('turn.smart_turn', false, true);
    expect(options()).toEqual(['Not set (On)', 'On', 'Off']);
    expect((inner['chosen'] as () => string)()).toBe('1');
    inner['choose']('0');
    inner['choose']('');
    expect(events['changed']).toEqual([true, undefined]);
  });

  it('names the choices of a list of values', () => {
    expect(draw('llm.thinking', undefined, 'off').options()).toEqual(['Not set (Off)', 'Off', 'On', 'As its server is set']);
  });

  it('takes one entry per line, and tells an empty list from one that is not set', () => {
    const {inner, events, prop} = draw('hold_phrases', undefined, ['One moment.', 'Still here.']);
    expect(prop('app-textarea', 'placeholder')).toBe('Not set (One moment. / Still here.)');
    inner['type']('Just a second\n\n  Almost  ');
    expect(events['changed']).toEqual([['Just a second', 'Almost']]);
    TestBed.resetTestingModule();
    expect(draw('hold_phrases', [], ['One moment.']).prop('app-textarea', 'placeholder')).toBe('None');
    TestBed.resetTestingModule();
    expect(draw('filler', '', 'One moment.').prop('app-textarea', 'placeholder')).toBe('Left out');
  });

  it('leaves out what would count, and takes that back', () => {
    const action = (drawn: ReturnType<typeof draw>) => drawn.root.querySelector('app-button')?.textContent?.trim() ?? null;
    for (const [path, counts, nothing, word] of [
      ['filler', 'One moment.', '', 'Leave out'],
      ['hold_phrases', ['One moment.'], [], 'Leave out'],
      ['checking_phrases', ["One moment, I'll check."], [], 'In its own words'],
    ] as const) {
      const unset = draw(path, undefined, counts);
      expect(action(unset)).toBe(word);
      unset.root.querySelector('app-button')!.dispatchEvent(new CustomEvent('clicked'));
      expect(unset.events['changed']).toEqual([nothing]);
      TestBed.resetTestingModule();
      const left = draw(path, nothing, counts);
      expect(action(left)).toBe('Reset');
      left.root.querySelector('app-button')!.dispatchEvent(new CustomEvent('clicked'));
      expect(left.events['changed']).toEqual([undefined]);
      TestBed.resetTestingModule();
      // Typed over, somebody else's, or nothing there to leave out.
      expect(action(draw(path, path === 'filler' ? 'Hm.' : ['Hm.'], counts))).toBeNull();
      TestBed.resetTestingModule();
      expect(action(draw(path, undefined, counts, {readOnly: true}))).toBeNull();
      TestBed.resetTestingModule();
      expect(action(draw(path, undefined, path === 'filler' ? undefined : []))).toBeNull();
      TestBed.resetTestingModule();
    }
    expect(action(draw('llm.temperature', undefined, 0.3))).toBeNull();
    TestBed.resetTestingModule();
    expect(draw('checking_phrases', [], ['x']).prop('app-textarea', 'placeholder')).toBe('In its own words');
  });
});

describe('VoicePickerComponent', () => {
  const eleven = modelOf(CHOICES, 'tts', DRAFT)!;
  const account = (...voices: object[]) => ({listTtsVoices: vi.fn().mockReturnValue(of({backend: 'elevenlabs', voices}))});
  const SARAH = {id: 'EXAVITQu4vr4xnSDxMaL', name: 'Sarah', labels: {accent: 'american', gender: 'female'}, preview_url: 'https://x.invalid/s.mp3', cloned: false};
  const ALMA = {id: 'v-41', name: 'Alma', labels: {}, preview_url: null, cloned: true};
  const draw = (api: object, value: object = {model: eleven.model}, model: object = eleven, more: object = {}) => {
    const drawn = mount(VoicePickerComponent, {model, value, projects: ['p-1'], errors: {}, readOnly: false, ...more}, 'en', api);
    TestBed.tick();
    drawn.detect();
    return drawn;
  };

  it("lists the voices of the model's account, the model's own as what counts, and marks the cloned ones", () => {
    const api = account(SARAH, ALMA);
    const {root, options, events, inner} = draw(api);
    expect(api.listTtsVoices).toHaveBeenCalledExactlyOnceWith('eleven_multilingual_v2', ['p-1']);
    expect(options()).toEqual(['Not set (Sarah — american · female)', 'Sarah — american · female', 'Alma (cloned)', words.voices.other]);
    expect(root.textContent).not.toContain(words.voices.consent);
    inner['choose']('v-41');
    inner['choose']('');
    expect(events['changed']).toEqual([{voice: 'v-41', voice_label: 'Alma'}, {voice: undefined, voice_label: undefined}]);
  });

  it('says what a cloned voice needs, and offers a sample only where there is one', () => {
    const cloned = draw(account(SARAH, ALMA), {model: eleven.model, voice: 'v-41'}).root;
    expect(cloned.textContent).toContain(words.voices.consent);
    expect(cloned.querySelector('app-button')).toBeNull();
    TestBed.resetTestingModule();
    expect(draw(account(SARAH, ALMA)).root.querySelector('app-button')?.textContent).toContain(words.voices.sample);
  });

  it('keeps showing a stored voice that is not in the list, by the name people gave it', () => {
    expect(draw(account(SARAH), {model: eleven.model, voice: 'gone', voice_label: 'Old Alma'}).options()).toContain('Old Alma (not in the list)');
  });

  it('asks for the name where no list can be read', () => {
    const {root, options, inner, events} = draw(account(), {model: eleven.model, voice_label: 'Alma'});
    expect(options()).toEqual([]);
    expect(root.textContent).toContain(words.voices.failed);
    inner['name']({voice: 'v-41'});
    inner['name']({voice: ''});
    expect(events['changed']).toEqual([{voice: 'v-41', voice_label: 'Alma'}, {voice: undefined, voice_label: 'Alma'}]);
  });

  it('says that it reads the list, and does not ask for a name meanwhile', () => {
    const waiting = new Subject();
    const {root} = draw({listTtsVoices: () => waiting});
    expect(root.textContent?.trim()).toBe(words.voices.loading);
  });

  it('knows the voices of a public model itself, and none of a server of one\'s own', () => {
    const model = (id: string) => CHOICES.stages.tts.models.find((each) => each.model === id)!;
    const api = account(SARAH);
    expect(draw(api, {model: 'kokoro-82m'}, model('kokoro-82m')).options()).toContain('af_heart [EN-US]');
    TestBed.resetTestingModule();
    const own = draw(api, {model: 'house-voices'}, model('house-voices'));
    expect(own.options()).toEqual([]);
    expect(own.root.textContent).not.toContain(words.voices.failed);
    expect(own.prop('app-input', 'placeholder')).toBe('Not set');
    expect(api.listTtsVoices).not.toHaveBeenCalled();
  });
});

describe('VoiceStageComponent', () => {
  const draw = (stage: string, engine: VoiceDraft = DRAFT, more: object = {}) =>
    mount(VoiceStageComponent, {stage, choices: CHOICES, engine, errors: {}, reset: null, room: '', readOnly: false, ...more});
  const facts = (root: HTMLElement) => [...root.querySelectorAll('li')].map((li) => li.textContent);

  it('lists the models, and why one cannot be chosen', () => {
    const {root, options} = draw('llm');
    expect(options()).toEqual([
      `${words.form.choose} [off]`, 'Gemma 4 12B Instruct (quantised, for conversations on the phone)', 'Qwen 3.8 27B', "GPT-6.2 Sol (can't be chosen) [off]",
    ]);
    expect(root.querySelector('summary')?.textContent).toBe("1 can't be chosen. Why?");
    expect(root.querySelector('dd')?.textContent).toBe(CHOICES.stages.llm.models[2].problem);
  });

  it('says whether something leaves the house, and nothing where that is not known', () => {
    expect(facts(draw('llm').root)).toEqual([words.stage.inside, 'Reads 12,288 tokens at once. That is its context window; an admin sets it under Admin → Models.']);
    TestBed.resetTestingModule();
    expect(facts(draw('tts').root)[0]).toBe(words.stage.tts.outside);
    TestBed.resetTestingModule();
    expect(facts(draw('llm', {llm: {model: 'qwen-3.8-27b'}}).root)).toEqual([]);
  });

  it('hides what the model does not take, names it, and says when it is stored all the same', () => {
    const {root, prop} = draw('tts', {tts: {model: 'eleven_v4_turbo', voice: 'v-41', settings: {speed: 1.1}}});
    expect((prop('app-voice-settings', 'settings') as {name: string}[]).map(({name}) => name)).toEqual(['stability', 'similarity_boost']);
    expect(facts(root).slice(1)).toEqual(["Can't be set for this model: Style, Speaker boost.", "Stored but not sent, because this model doesn't take it: Speed."]);
  });

  it('says that a setting of the talk has no effect here', () => {
    expect(facts(draw('tts').root).slice(1)).toEqual([
      "Can't be set for this model: Clone strength.", "Set for the whole talk, but this model isn't told: Language.",
    ]);
  });

  it('keeps a stored model that is not offered, without settings it does not know', () => {
    const {root, options} = draw('llm', {llm: {model: 'gone', temperature: 0.4}});
    expect(options()).toContain('gone — not available to you');
    expect(root.textContent).toContain(words.stage.unlisted);
    expect(root.querySelector('app-voice-settings')).toBeNull();
  });

  it('counts what is set under Advanced, and opens it for a refusal', () => {
    const {prop, given, detect} = draw('llm');
    expect(prop('app-expander', 'chip')).toBe('1 set');
    expect(prop('app-expander', 'expanded')).toBe(false);
    given['errors'].set({'llm.temperature': 'no'});
    detect();
    expect(prop('app-expander', 'expanded')).toBe(false);
    given['errors'].set({'llm.top_p': 'no'});
    detect();
    expect(prop('app-expander', 'expanded')).toBe(true);
    // Open stays open.
    given['errors'].set({});
    detect();
    expect(prop('app-expander', 'expanded')).toBe(true);
  });

  it('says how many settings went, and gives them back', () => {
    const {root, events} = draw('llm', DRAFT, {reset: {count: 2, model: 'Gemma'}});
    expect(root.querySelector('.notice')?.textContent).toContain('2 settings of “Gemma” were removed.');
    root.querySelector('.notice app-button')!.dispatchEvent(new CustomEvent('clicked'));
    expect(events['undone']).toHaveLength(1);
  });

  it('stores a voice beside its settings, and none where none is set', () => {
    const {inner, events} = draw('tts');
    inner['speakWith']({...DRAFT.tts, settings: {speed: 1.1}}, {voice: 'v-7', voice_label: undefined});
    inner['speakWith'](DRAFT.tts, {});
    expect((events['changed'] as VoiceDraft[]).map(({tts}) => tts)).toEqual([
      {model: 'eleven_multilingual_v2', voice: 'v-7', settings: {speed: 1.1}}, {model: 'eleven_multilingual_v2'},
    ]);
  });
});

describe('VoiceStagesComponent', () => {
  const draw = (more: object = {}) => {
    const drawn = mount(VoiceStagesComponent, {choices: CHOICES, engine: DRAFT, errors: {}, room: '', readOnly: false, ...more});
    /** What the page does with a change. */
    const follow = () => {
      drawn.given['engine'].set(drawn.events['changed'].at(-1));
      drawn.detect();
    };
    const engine = () => drawn.given['engine']() as VoiceDraft;
    return {...drawn, follow, engine, resets: () => [...drawn.root.querySelectorAll('app-voice-stage')].map((stage) => (stage as unknown as {reset: unknown}).reset)};
  };

  it('gives back the model before with its settings, also through one without any', () => {
    const {inner, follow, engine, resets} = draw();
    inner['choose']('llm', 'qwen-3.8-27b');
    follow();
    expect(engine().llm).toEqual({model: 'qwen-3.8-27b'});
    expect(resets()).toEqual([null, expect.objectContaining({count: 2, model: CHOICES.stages.llm.models[0].label}), null]);
    inner['choose']('llm', 'gemma-4-12b-it');
    follow();
    expect(engine().llm).toEqual({model: 'gemma-4-12b-it'});
    inner['undo']('llm');
    follow();
    expect(engine()).toEqual(DRAFT);
    expect(resets()).toEqual([null, null, null]);
  });

  it('says nothing where nothing went', () => {
    const {inner, follow, resets} = draw();
    inner['choose']('tts', 'eleven_v4_turbo');
    follow();
    inner['choose']('stt', 'scribe_v3');
    follow();
    expect(resets()).toEqual([null, null, null]);
  });

  it('starts from a copy of an installed voice, says what it lacks, and takes it back while it is untouched', () => {
    const {root, options, inner, follow, engine} = draw();
    expect(options()).toEqual([`${words.from.choose} [off]`, 'Evening voice of the Grand Hotel', "Workshop, short and quick (can't be copied) [off]"]);
    inner['copy']('cascade-hotel-evening');
    follow();
    const installed = CHOICES.gateways[0].models[0];
    expect(engine()).toEqual(installed.engine);
    expect(engine()).not.toBe(installed.engine);
    expect(root.querySelector('.notice')?.textContent).toContain('Copied from “Evening voice of the Grand Hotel”.');
    expect(root.querySelector('.notice')?.textContent).toContain('Not in the copy: prompt.');
    inner['undoCopy']();
    follow();
    expect(engine()).toEqual(DRAFT);

    inner['copy']('cascade-hotel-evening');
    follow();
    inner['choose']('llm', 'qwen-3.8-27b');
    follow();
    expect(root.querySelector('.notice')).not.toBeNull();
    expect(root.querySelector('.notice app-button')).toBeNull();
  });

  it('says first whether anything here can speak with it', () => {
    const gateway = CHOICES.gateways[0];
    expect(draw().root.querySelector('.warn')).toBeNull();
    for (const [gateways, text] of [
      [[{...gateway, own_voices: false}], words.own.no], [[{...gateway, own_voices: null}], words.own.unknown], [[], words.own.none],
    ] as const) {
      TestBed.resetTestingModule();
      expect(draw({choices: {...CHOICES, gateways}}).root.firstElementChild?.textContent).toBe(text);
    }
  });

  it('opens the closed part a refusal stands in', () => {
    const {root} = draw({errors: {'turn.vad_confidence': 'no'}});
    expect([...root.querySelectorAll('app-expander')].map((each) => (each as unknown as {expanded: boolean}).expanded)).toEqual([true, false]);
  });

  it('draws every setting of the talk once, those few people need last', () => {
    const {root} = draw();
    const parts = [...root.querySelectorAll('app-voice-settings')].map((part) => (part as unknown as {settings: {path: string}[]}).settings.map(({path}) => path));
    expect(parts[0]).toEqual(['language']);
    expect(parts[1]).toEqual(['turn.smart_turn_stop_secs', 'barge_in.min_speech_secs', 'barge_in.min_words', 'barge_in.backchannels']);
    expect(parts[4]).toEqual(['hold_max', 'hold_later_secs']);
    expect(parts.flat().sort()).toEqual(talkSettings(CHOICES).map(({path}) => path).sort());
  });
});
