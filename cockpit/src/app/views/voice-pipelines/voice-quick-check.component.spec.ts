import {CUSTOM_ELEMENTS_SCHEMA, signal, ɵresolveComponentResources} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {TranslocoPipe, TranslocoService, TranslocoTestingModule} from '@jsverse/transloco';
import {afterEach, beforeAll, describe, expect, it, vi} from 'vitest';
import de from '../../../assets/i18n/de-DE.json';
import en from '../../../assets/i18n/en.json';
import {OwnVoiceEngine, VoiceLive} from '../../core/models/voice.model';
import {VoiceTestFinished, VoiceTestRefusal, VoiceTestStep} from '../../core/models/voice-test.model';
import {VoiceTestRun, VoiceTestService} from '../../core/services/voice-test.service';
import {VoiceQuickCheckComponent} from './voice-quick-check.component';

const T = en.voicePipelines.check;
const STAGES: VoiceLive = {
  engine: {
    language: 'en',
    stt: {model: 'scribe-north'}, llm: {model: 'gemma-lake'}, tts: {model: 'eleven-hill', voice: 'Ada'},
  } as unknown as OwnVoiceEngine,
  prompt: 'Calm.',
  test: {knows: {facts: 'Open.'}},
};
const SPEAK: VoiceTestStep = {type: 'step', step: 'speak', stage: 'tts', seconds: 0.84, right: true, first_s: 0.31, said: 'Good morning.'};
const HEAR: VoiceTestStep = {type: 'step', step: 'hear', stage: 'stt', seconds: 0.36, right: true, heard: 'Good mourning.'};
const ANSWER: VoiceTestStep = {type: 'step', step: 'answer', stage: 'llm', seconds: 1.27, right: true, said: 'Yes, quite well.'};
const HAND_OVER: VoiceTestStep = {type: 'step', step: 'hand_over', stage: 'llm', seconds: 0.92, right: true, got: 'handed_over', request: 'Parcel for Weber?'};
const failed = (step: VoiceTestStep, kind: string): VoiceTestStep => ({type: 'step', step: step.step, stage: step.stage, seconds: 0.12, right: null, kind});

describe('VoiceQuickCheckComponent', () => {
  beforeAll(() => ɵresolveComponentResources(() => Promise.resolve('')));
  afterEach(() => TestBed.resetTestingModule());

  function mount(first: VoiceLive = STAGES, {locale = 'en', disabled = false, brief = false} = {}) {
    const close = vi.fn();
    let test!: VoiceTestRun;
    const tests = {start: vi.fn((live: VoiceLive) => (test = new VoiceTestRun(live, close)))};
    TestBed.configureTestingModule({
      imports: [VoiceQuickCheckComponent, TranslocoTestingModule.forRoot({
        langs: {en, 'de-DE': de}, translocoConfig: {availableLangs: ['en', 'de-DE'], defaultLang: locale}})],
      providers: [{provide: VoiceTestService, useValue: tests}],
    });
    TestBed.overrideComponent(VoiceQuickCheckComponent, {set: {imports: [TranslocoPipe], schemas: [CUSTOM_ELEMENTS_SCHEMA]}});
    const transloco = TestBed.inject(TranslocoService);
    transloco.setTranslation(en, 'en');
    transloco.setTranslation(de, 'de-DE');
    transloco.setActiveLang(locale);
    const fixture = TestBed.createComponent(VoiceQuickCheckComponent);
    const live = signal(first);
    Object.defineProperty(fixture.componentInstance, 'live', {value: live});
    Object.defineProperty(fixture.componentInstance, 'disabled', {value: signal(disabled)});
    Object.defineProperty(fixture.componentInstance, 'brief', {value: signal(brief)});
    const refused = vi.fn();
    fixture.componentInstance.refused.subscribe(refused);
    fixture.detectChanges();
    const root = fixture.nativeElement as HTMLElement;
    const control = () => root.querySelector('app-voice-test-control') as (HTMLElement & Record<string, unknown>) | null;
    const words = (element: Element | null) => element?.textContent?.replace(/\s+/g, ' ').trim() ?? '';
    const begin = () => {
      control()!.dispatchEvent(new CustomEvent('began'));
      fixture.detectChanges();
    };
    const comes = (...lines: (VoiceTestStep | VoiceTestFinished | {type: 'started'; max_duration_s: number; not_tested: string[]})[]) => {
      lines.forEach((line) => test.take(line));
      fixture.detectChanges();
    };
    const refuse = (refusal: VoiceTestRefusal) => {
      test.refuse(refusal);
      fixture.detectChanges();
    };
    /** `[what, which model, the time, how it stands]` and the sentence below. */
    const steps = () => [...root.querySelectorAll('li')].map((step) => ({
      head: ['.name', '.model', '.time'].map((part) => words(step.querySelector(part))),
      state: step.querySelector('.state')?.getAttribute('aria-label'),
      says: [...step.querySelectorAll('p')].map(words),
    }));
    return {fixture, tests, live, root, control, words, begin, comes, refuse, steps, refused, close, test: () => test};
  }

  it('asks with one tap, and says of every step which model it is and how long it took', () => {
    const {begin, tests, comes, steps, control} = mount();
    expect(control()!['disabled']).toBe(false);
    expect(steps()).toEqual([]);
    begin();
    // What the voice is tried with in writing is no part of it.
    expect(tests.start).toHaveBeenCalledWith({engine: STAGES.engine, prompt: 'Calm.'}, {mode: 'quick'});
    expect(steps()).toEqual([
      {head: ['Speaks', 'eleven-hill', ''], state: T.state.running, says: []},
      {head: ['Hears', 'scribe-north', ''], state: T.state.waiting, says: []},
      {head: ['Answers', 'gemma-lake', ''], state: T.state.waiting, says: []},
      {head: ['Asks the agent', 'gemma-lake', ''], state: T.state.waiting, says: []},
    ]);
    comes(SPEAK);
    expect(steps().map(({state}) => state)).toEqual([T.state.good, T.state.running, T.state.waiting, T.state.waiting]);
    comes(HEAR, ANSWER, HAND_OVER, {type: 'finished', reason: 'done'});
    expect(steps()).toEqual([
      {head: ['Speaks', 'eleven-hill', '0.8 s'], state: T.state.good, says: ['First sound after 0.3 s.']},
      {head: ['Hears', 'scribe-north', '0.4 s'], state: T.state.good, says: ['Understood: “Good mourning.”']},
      {head: ['Answers', 'gemma-lake', '1.3 s'], state: T.state.good, says: ['Said: “Yes, quite well.”']},
      {head: ['Asks the agent', 'gemma-lake', '0.9 s'], state: T.state.good, says: ["Asked for what it can't know: “Parcel for Weber?”"]},
    ]);
    expect(control()!['result']).toBe(T.allGood);
  });

  it('says of a failure whose it is and what to do, and why the rest was left out', () => {
    const {begin, comes, steps, control} = mount();
    begin();
    comes(failed(SPEAK, 'key_refused'), {...failed(HEAR, 'no_sound'), seconds: null}, failed(ANSWER, 'not_reached'),
      {...failed(HAND_OVER, 'no_model'), seconds: null}, {type: 'finished', reason: 'done'});
    expect(steps()).toEqual([
      {head: ['Speaks', 'eleven-hill', '0.1 s'], state: T.state.bad,
        says: ['The server of eleven-hill refused the key. An admin sets the right key under Admin → Models.']},
      {head: ['Hears', 'scribe-north', ''], state: T.state.skipped, says: [T.skipped.no_sound]},
      {head: ['Answers', 'gemma-lake', '0.1 s'], state: T.state.bad,
        says: ['The server of gemma-lake was not reached. Check that it is running; an admin checks the address under Admin → Models.']},
      {head: ['Asks the agent', 'gemma-lake', ''], state: T.state.skipped, says: [T.skipped.no_model]},
    ]);
    expect(control()!['result']).toBe('');
  });

  it('sends the person to the operator of an installed voice', () => {
    const {begin, comes, steps} = mount({engine: {model: 'cascade-lobby'}});
    begin();
    comes(failed(SPEAK, 'not_found'), failed(HEAR, 'too_many'), failed(ANSWER, 'of_a_newer_server'));
    expect(steps().map(({head, says}) => [head[1], says[0]])).toEqual([
      ['cascade-lobby', `The server does not know cascade-lobby, its voice, or the address. ${en.voicePipelines.test.installedTodo}`],
      ['cascade-lobby', `The server of cascade-lobby has too many requests. ${en.voicePipelines.test.todo.too_many}`],
      ['cascade-lobby', `The server of cascade-lobby reported an error. ${en.voicePipelines.test.todo.error}`],
      ['cascade-lobby', undefined],
    ]);
  });

  it('tells a server that works from a voice that does the wrong thing', () => {
    const {begin, comes, steps, control} = mount();
    begin();
    comes(SPEAK, {...HEAR, right: false, heard: 'Gut morgen kenn'}, {...ANSWER, right: false, said: ''},
      {...HAND_OVER, right: false, got: 'answered', request: null, said: 'Yes, it came at 9.'}, {type: 'finished', reason: 'done'});
    expect(steps().slice(1).map(({state, says}) => [state, says])).toEqual([
      [T.state.bad, [T.bad.hear.replace('{{text}}', 'Gut morgen kenn')]],
      [T.state.bad, [T.bad.answer]],
      [T.state.bad, [T.bad.hand_over.replace('{{text}}', 'Yes, it came at 9.'), T.bad.situations]],
    ]);
    expect(control()!['result']).toBe('');
    begin();
    comes({...HEAR, right: false, heard: ''}, {...HAND_OVER, right: false, got: 'silent', request: null, said: ''});
    expect(steps().flatMap(({says}) => says)).toEqual([T.bad.hearNothing, T.bad.handOverNothing, T.bad.situations]);
  });

  it('marks a question to the agent that SRW had to ask itself', () => {
    const {begin, comes, steps, root} = mount();
    begin();
    comes({...HAND_OVER, repaired: true});
    expect(steps()[3]).toMatchObject({state: T.state.good, says: ["Asked for what it can't know: “Parcel for Weber?”", T.repaired]});
    expect(root.querySelectorAll('li')[3].getAttribute('data-state')).toBe('warned');
  });

  it('in German, with a comma', () => {
    const {begin, comes, steps} = mount(STAGES, {locale: 'de-DE'});
    begin();
    comes(SPEAK, failed(HEAR, 'no_balance'));
    expect(steps().slice(0, 2)).toEqual([
      {head: ['Spricht', 'eleven-hill', '0,8 s'], state: 'Funktioniert', says: ['Erster Ton nach 0,3 s.']},
      {head: ['Hört', 'scribe-north', '0,1 s'], state: 'Funktioniert nicht',
        says: ['Das Konto hinter scribe-north hat kein Guthaben mehr. Laden Sie es beim Anbieter auf und versuchen Sie es dann noch einmal.']},
    ]);
  });

  it('knows when the form is not what was tested any more', () => {
    const {begin, comes, live, fixture, control, steps} = mount();
    begin();
    comes(SPEAK, {type: 'finished', reason: 'done'});
    // The situations are not what it is about.
    live.set({...STAGES, test: {knows: {facts: 'Closed.'}}});
    fixture.detectChanges();
    expect(control()!['changed']).toBe(false);
    live.set({...STAGES, engine: {...(STAGES.engine as OwnVoiceEngine), tts: {model: 'eleven-valley'}}});
    fixture.detectChanges();
    expect(control()!['changed']).toBe(true);
    // The result still says which model it was about.
    expect(steps()[0].head[1]).toBe('eleven-hill');
  });

  it('tells the form what it was refused for, once', () => {
    const {begin, refuse, refused, steps, fixture} = mount();
    begin();
    refuse({code: 'voice_refused', message: 'There is no such voice.', field: 'live.engine.tts.voice'});
    fixture.detectChanges();
    expect(refused.mock.calls).toEqual([[{field: 'live.engine.tts.voice', message: 'There is no such voice.'}]]);
    expect(steps()).toEqual([]);
    begin();
    refuse({code: 'test_running', message: 'One at a time.'});
    expect(refused).toHaveBeenCalledTimes(1);
  });

  it('waits for a form that is whole', () => {
    expect(mount(STAGES, {disabled: true}).control()!['disabled']).toBe(true);
  });

  it('says why there is none for GPT-Live, instead of a dead button', () => {
    const {control, root} = mount({engine: {model: 'gpt-live-1.5'}});
    expect(control()).toBeNull();
    expect(root.textContent).toContain(`${T.gptLive} ${T.gptLiveTalk}`);
    expect(root.textContent).not.toContain(T.hint);
  });

  describe('in brief, where a voice is only named', () => {
    it('is one button, says where it is, and then only that all is well', () => {
      const {begin, comes, control, root, steps} = mount(STAGES, {brief: true});
      expect(root.querySelector('h2')).toBeNull();
      expect(root.querySelector('.hint')).toBeNull();
      expect(control()!['start']).toBe(T.title);
      begin();
      expect(control()!['progress']).toBe('Speaks · 1/4');
      comes(SPEAK, HEAR);
      expect(control()!['progress']).toBe('Answers · 3/4');
      expect(steps()).toEqual([]);
      comes(ANSWER, HAND_OVER, {type: 'finished', reason: 'done'});
      expect(steps()).toEqual([]);
      expect([control()!['progress'], control()!['result']]).toEqual(['', `${T.allGood} First sound after 0.3 s.`]);
    });

    it('shows each step that is not simply good, and nothing about a form around it', () => {
      const {begin, comes, control, steps} = mount(STAGES, {brief: true});
      begin();
      comes(SPEAK, {...failed(HEAR, 'no_sound'), seconds: null}, failed(ANSWER, 'not_reached'),
        {...HAND_OVER, right: false, got: 'answered', request: null, said: 'Yes, it came at 9.'}, {type: 'finished', reason: 'done'});
      expect(steps().map(({head, says}) => [head[0], says])).toEqual([
        ['Hears', [T.skipped.no_sound]],
        ['Answers', ['The server of gemma-lake was not reached. Check that it is running; an admin checks the address under Admin → Models.']],
        ['Asks the agent', [T.bad.hand_over.replace('{{text}}', 'Yes, it came at 9.')]],
      ]);
      expect(control()!['result']).toBe('');
      begin();
      comes(SPEAK, HEAR, ANSWER, {...HAND_OVER, repaired: true}, {type: 'finished', reason: 'done'});
      expect(steps().map(({head}) => head[0])).toEqual(['Asks the agent']);
      expect(control()!['result']).toContain(T.allGood);
    });

    it('does not send a person to a talk that is not there', () => {
      const {control, root, words} = mount({engine: {model: 'gpt-live-1.5'}}, {brief: true});
      expect(control()).toBeNull();
      expect(words(root)).toBe(T.gptLive);
    });
  });

  it('ends with the form it stands in', () => {
    const {begin, fixture, close} = mount();
    begin();
    fixture.destroy();
    expect(close).toHaveBeenCalledTimes(1);
  });
});
