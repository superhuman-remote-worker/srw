import {CUSTOM_ELEMENTS_SCHEMA, TemplateRef, signal, ɵresolveComponentResources} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {TranslocoPipe, TranslocoService, TranslocoTestingModule} from '@jsverse/transloco';
import {afterEach, beforeAll, describe, expect, it, vi} from 'vitest';
import de from '../../../assets/i18n/de-DE.json';
import en from '../../../assets/i18n/en.json';
import {LiveTalkLine} from '../../core/audio/live-talk-client';
import {TalkTurn} from '../../core/audio/talk-turns';
import {VoiceLive} from '../../core/models/voice.model';
import {LiveTalk, LiveTalkService} from '../../core/services/live-talk.service';
import {VoiceTalkTestComponent} from './voice-talk-test.component';

const T = en.voicePipelines.talk;
const LIVE: VoiceLive = {engine: {model: 'cascade-lobby'}, prompt: 'Calm.'};
const TEST: LiveTalk = {
  automationId: null, name: 'Test of this voice', phase: 'talking', jobId: null, startedAt: 1, endedAt: null, outcome: '',
  test: {delayS: 7, maxS: 300},
};
const TURN: TalkTurn = {
  turn: 1, line: 0, firstMs: 853, answerMs: 8461, delegated: true, pageMs: 64,
  stages: {turnMs: 412, hearingMs: 131, modelMs: 253, voiceMs: 188},
};

describe('VoiceTalkTestComponent', () => {
  beforeAll(() => ɵresolveComponentResources(() => Promise.resolve('')));
  afterEach(() => TestBed.resetTestingModule());

  function mount(current: LiveTalk | null = null, {locale = 'en', disabled = false} = {}) {
    const talks = {
      talk: signal(current),
      active: () => ['connecting', 'talking'].includes(talks.talk()?.phase ?? ''),
      lines: signal<LiveTalkLine[]>([]),
      turns: signal<TalkTurn[]>([]),
      tryVoice: vi.fn(async () => undefined), end: vi.fn(), dismiss: vi.fn(),
    };
    TestBed.configureTestingModule({
      imports: [VoiceTalkTestComponent, TranslocoTestingModule.forRoot({
        langs: {en, 'de-DE': de}, translocoConfig: {availableLangs: ['en', 'de-DE'], defaultLang: locale}})],
      providers: [{provide: LiveTalkService, useValue: talks}],
    });
    TestBed.overrideComponent(VoiceTalkTestComponent, {set: {imports: [TranslocoPipe], schemas: [CUSTOM_ELEMENTS_SCHEMA]}});
    const transloco = TestBed.inject(TranslocoService);
    transloco.setTranslation(en, 'en');
    transloco.setTranslation(de, 'de-DE');
    transloco.setActiveLang(locale);
    const fixture = TestBed.createComponent(VoiceTalkTestComponent);
    const live = signal(LIVE);
    Object.defineProperty(fixture.componentInstance, 'live', {value: live});
    Object.defineProperty(fixture.componentInstance, 'disabled', {value: signal(disabled)});
    const refused = vi.fn();
    fixture.componentInstance.refused.subscribe(refused);
    fixture.detectChanges();
    const root = fixture.nativeElement as HTMLElement;
    const part = (selector: string) => root.querySelector(selector) as (HTMLElement & Record<string, unknown>) | null;
    const words = (element: Element | null) => element?.textContent?.replace(/\s+/g, ' ').trim();
    const tap = (selector: string) => {
      part(selector)!.dispatchEvent(new CustomEvent('clicked'));
      fixture.detectChanges();
    };
    /** The times under one answer, as the transcript shows them. */
    const times = (turn: TalkTurn) => {
      const view = (part('app-live-transcript')!['turnTemplate'] as TemplateRef<unknown>).createEmbeddedView({$implicit: turn});
      view.detectChanges();
      const element = view.rootNodes.find((node): node is HTMLElement => node instanceof HTMLElement)!;
      return {
        said: [...element.querySelectorAll(':scope > app-badge, :scope > span')].map(words),
        why: [...element.querySelectorAll('dl > div')].map((stage) => [words(stage.querySelector('dt')), words(stage.querySelector('dd'))]),
      };
    };
    return {fixture, talks, live, root, part, tap, times, refused, words};
  }

  it('talks with what the form has now', () => {
    const {part, tap, talks, live, fixture, words} = mount();
    expect(words(part('.begin'))).toBe(T.start);
    expect(part('app-live-transcript')).toBeNull();
    live.set({engine: {model: 'cascade-attic'}});
    fixture.detectChanges();
    tap('.begin');
    expect(talks.tryVoice).toHaveBeenCalledWith({engine: {model: 'cascade-attic'}}, 'Test of this voice');
  });

  it('waits for a form that is whole, and for the talk that is on', () => {
    expect(mount(null, {disabled: true}).part('.begin')!['disabled']).toBe(true);
    TestBed.resetTestingModule();
    const {part, root, tap, talks} = mount({...TEST, automationId: 'auto-1', test: undefined});
    expect(part('.begin')!['disabled']).toBe(true);
    expect(root.textContent).toContain(en.liveTalk.oneAtATime);
    // Somebody else's talk: it is neither shown here nor ended with the form.
    expect(part('app-live-transcript')).toBeNull();
    expect(() => tap('.end')).toThrow();
    TestBed.resetTestingModule();
    expect(talks.end).not.toHaveBeenCalled();
    expect(talks.dismiss).not.toHaveBeenCalled();
  });

  it('puts the times under the answer, before what is said next', () => {
    const {part, talks, fixture} = mount(TEST);
    const line = (speaker: 'user' | 'assistant', text: string) => ({id: '', speaker, text, final: true});
    talks.lines.set([line('user', 'Is a room free?'), line('assistant', 'One moment.'), line('assistant', ' Yes, 417.'), line('user', 'Thanks.')]);
    talks.turns.set([TURN]);
    fixture.detectChanges();
    expect(part('app-live-transcript')!['timeline']).toEqual([
      {type: 'transcript', id: 0, speaker: 'caller', text: 'Is a room free?'},
      {type: 'transcript', id: 1, speaker: 'assistant', text: 'One moment. Yes, 417.'},
      {type: 'turn', id: 'turn-1', turn: TURN},
      {type: 'transcript', id: 3, speaker: 'caller', text: 'Thanks.'},
    ]);
  });

  it('says how long it took, whether it asked the agent, and what it waited for', () => {
    const {times, part} = mount(TEST);
    expect(times(TURN)).toEqual({
      said: ['Asked the agent', 'First sound after 0.9 s', "Answer after 8.5 s, 7 s of it are the test's wait"],
      why: [
        [T.stage.turn, '0.41 s'], [T.stage.hearing, '0.13 s'], [T.stage.model, '0.25 s'], [T.stage.voice, '0.19 s'], [T.stage.page, '0.06 s'],
      ],
    });
    expect(times({...TURN, delegated: false, answerMs: null, pageMs: null}).said).toEqual(['Answered by itself', 'First sound after 0.9 s']);
    expect(part('.measured')).toBeNull();
  });

  it('in German, with a comma', () => {
    expect(mount(TEST, {locale: 'de-DE'}).times(TURN).said).toEqual([
      'Hat den Agenten gefragt', 'Erster Ton nach 0,9 s', 'Antwort nach 8,5 s, davon 7 s Wartezeit des Tests',
    ]);
  });

  it('says of GPT-Live who took the times, and shows no stages', () => {
    const {talks, times, part, fixture, words} = mount(TEST);
    const turn = {...TURN, stages: null, pageMs: null};
    talks.turns.set([turn]);
    fixture.detectChanges();
    expect(times(turn).why).toEqual([]);
    expect(words(part('.measured'))).toBe(T.measuredHere);
  });

  it('says that the form has changed since the talk began', () => {
    const {tap, talks, part, live, fixture} = mount();
    tap('.begin');
    talks.talk.set(TEST);
    fixture.detectChanges();
    expect(part('.changed')).toBeNull();
    live.set({...LIVE, prompt: 'Brisk.'});
    fixture.detectChanges();
    expect(part('.changed')).not.toBeNull();
    live.set({...LIVE});
    fixture.detectChanges();
    expect(part('.changed')).toBeNull();
  });

  it('hands the form what the server refused, once', () => {
    const {talks, refused, fixture, live, part, words} = mount();
    const failed = {...TEST, phase: 'failed' as const, test: undefined, outcome: 'A pause of 9 s is too long', field: 'live.engine.turn.max_silence_ms'};
    talks.talk.set(failed);
    fixture.detectChanges();
    live.set({...LIVE, prompt: 'Brisk.'});
    fixture.detectChanges();
    expect(refused.mock.calls).toEqual([[{field: 'live.engine.turn.max_silence_ms', message: 'A pause of 9 s is too long'}]]);
    expect(words(part('.begin'))).toBe(T.again);
    talks.talk.set({...failed, field: undefined});
    fixture.detectChanges();
    expect(refused).toHaveBeenCalledOnce();
  });

  it('ends with the button, and with the form', () => {
    const {tap, talks} = mount(TEST);
    tap('.end');
    expect(talks.end).toHaveBeenCalledOnce();
    TestBed.resetTestingModule();
    expect(talks.end).toHaveBeenCalledTimes(2);
    expect(talks.dismiss).toHaveBeenCalledOnce();
  });
});
