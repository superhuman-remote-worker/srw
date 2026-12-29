import {CUSTOM_ELEMENTS_SCHEMA, Type, WritableSignal, signal, ɵresolveComponentResources} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {TranslocoPipe, TranslocoService, TranslocoTestingModule} from '@jsverse/transloco';
import {Observable, of, throwError} from 'rxjs';
import {afterEach, beforeAll, describe, expect, it, vi} from 'vitest';
import de from '../../../assets/i18n/de-DE.json';
import en from '../../../assets/i18n/en.json';
import {OwnVoiceEngine, VoiceLive} from '../../core/models/voice.model';
import {
  VoiceSituation, VoiceTest, VoiceTestAnswer, VoiceTestExamples, VoiceTestLine, VoiceTestRefusal,
} from '../../core/models/voice-test.model';
import {AutomationsService} from '../../core/services/automations.service';
import {LiveTalkService} from '../../core/services/live-talk.service';
import {VoiceTestRun, VoiceTestService} from '../../core/services/voice-test.service';
import {VoiceSituationComponent} from './voice-situation.component';
import {VoiceSituationsComponent} from './voice-situations.component';
import {VoiceTestControlComponent} from './voice-test-control.component';
import {VoiceTestKnowsComponent} from './voice-test-knows.component';
import {planOf} from './voice-tests';

const T = en.voicePipelines.tryText;
const TEST = en.voicePipelines.test;
const HOURS: VoiceSituation = {say: 'When do you open?', handover: 'must_not', must_say: ['7:40|twenty to eight']};
const CAR: VoiceSituation = {say: 'Is my car ready?', handover: 'must', answer: 'From 16:20.', must_say: ['16:20']};
const SHIPPED: VoiceTestExamples = {
  examples: [
    {name: 'workshop-en', title: 'Gate Workshop', language: 'en', test: {knows: {persona: 'Friendly.', facts: '- Open from 7:40.'}, situations: [HOURS, CAR]}},
    {name: 'werkstatt-de', title: 'Werkstatt am Tor', language: 'de', test: {knows: {facts: '- Offen ab 7:40.'}, situations: [{say: 'Ab wann?', handover: 'must_not'}]}},
  ],
  runs: 4,
  max_runs: 9,
};
const LIVE: VoiceLive = {
  engine: {language: 'en', stt: {model: 'scribe-north'}, llm: {model: 'gemma-lake'}, tts: {model: 'eleven-hill'}} as unknown as OwnVoiceEngine,
  prompt: 'Calm.',
};
const answer = (change: Partial<VoiceTestAnswer> = {}): VoiceTestAnswer =>
  ({type: 'run', situation: 0, run: 1, got: 'answered', right: true, why: [], said: 'From 7:40.', seconds: 0.44, ...change});

beforeAll(() => ɵresolveComponentResources(() => Promise.resolve('')));
afterEach(() => TestBed.resetTestingModule());

/** One component with its inputs as signals; its children are only elements. */
function mount<T>(component: Type<T>, inputs: Record<string, unknown>, {locale = 'en', providers = [] as unknown[]} = {}) {
  TestBed.configureTestingModule({
    imports: [component, TranslocoTestingModule.forRoot({
      langs: {en, 'de-DE': de}, translocoConfig: {availableLangs: ['en', 'de-DE'], defaultLang: locale}})],
    providers: providers as [],
  });
  TestBed.overrideComponent(component, {set: {imports: [TranslocoPipe], schemas: [CUSTOM_ELEMENTS_SCHEMA]}});
  const transloco = TestBed.inject(TranslocoService);
  transloco.setTranslation(en, 'en');
  transloco.setTranslation(de, 'de-DE');
  transloco.setActiveLang(locale);
  const fixture = TestBed.createComponent(component);
  const signals = Object.fromEntries(Object.entries(inputs).map(([name, value]) => [name, signal(value)]));
  for (const [name, value] of Object.entries(signals)) Object.defineProperty(fixture.componentInstance, name, {value});
  fixture.detectChanges();
  const root = fixture.nativeElement as HTMLElement;
  type Part = HTMLElement & Record<string, unknown>;
  const words = (element: Element | null | undefined) => element?.textContent?.replace(/\s+/g, ' ').trim() ?? '';
  return {
    fixture, signals, root, words,
    part: (selector: string) => root.querySelector(selector) as Part | null,
    parts: (selector: string) => [...root.querySelectorAll(selector)] as Part[],
    /** What a child says, by the name of its output. */
    says: (element: HTMLElement | null, event: string) => {
      element!.dispatchEvent(new CustomEvent(event));
      fixture.detectChanges();
    },
  };
}

describe('VoiceSituationsComponent', () => {
  function open(first: VoiceLive = LIVE, {examples = of(SHIPPED) as Observable<VoiceTestExamples>, ...inputs}: Record<string, unknown> & {examples?: Observable<VoiceTestExamples>} = {}) {
    const close = vi.fn();
    let test: VoiceTestRun | undefined;
    const tests = {examples: vi.fn(() => examples), start: vi.fn((live: VoiceLive) => (test = new VoiceTestRun(live, close)))};
    const page = mount(VoiceSituationsComponent, {live: first, language: null, disabled: false, readOnly: false, ...inputs},
      {providers: [{provide: VoiceTestService, useValue: tests}]});
    const edited = vi.fn();
    const refused = vi.fn();
    page.fixture.componentInstance.edited.subscribe((next) => {
      edited(next);
      // As the form does it.
      const {test: _, ...voice} = page.signals['live']() as VoiceLive;
      page.signals['live'].set({...voice, ...(next && {test: next})});
    });
    page.fixture.componentInstance.refused.subscribe(refused);
    const component = page.fixture.componentInstance as unknown as Record<string, (...args: unknown[]) => unknown>;
    /** A child's output with a value: the element carries no Angular event here. */
    const call = (name: string, ...args: unknown[]) => {
      component[name].apply(page.fixture.componentInstance, args);
      page.fixture.detectChanges();
    };
    const comes = (...lines: VoiceTestLine[]) => {
      lines.forEach((line) => test!.take(line));
      page.fixture.detectChanges();
    };
    const refuse = (refusal: VoiceTestRefusal) => {
      test!.refuse(refusal);
      page.fixture.detectChanges();
    };
    return {
      ...page, tests, edited, refused, close, call, comes, refuse,
      control: () => page.part('app-voice-test-control')!,
      begin: () => page.says(page.part('app-voice-test-control'), 'began'),
      rows: () => page.parts('app-voice-situation'),
      live: (next: VoiceLive) => {
        page.signals['live'].set(next);
        page.fixture.detectChanges();
      },
    };
  }

  it('begins with the example in the language of the voice, and asks exactly that', () => {
    const {rows, begin, tests, words, part, control} = open(LIVE, {language: 'de'});
    expect(rows().map((row) => row['situation'])).toEqual([{say: 'Ab wann?', handover: 'must_not'}]);
    expect(words(part('.plan'))).toBe('1 situation × 4 = 4 questions');
    expect(control()['disabled']).toBe(false);
    begin();
    expect(tests.start).toHaveBeenCalledWith(
      {...LIVE, test: {situations: [{say: 'Ab wann?', handover: 'must_not'}], knows: {example: 'werkstatt-de'}}}, {mode: 'situations', runs: 4});
  });

  it('asks as often as the person says, up to what the server allows', () => {
    const {fixture, part, parts, tests, begin, words} = open();
    expect(parts('app-select option').map(words)).toEqual(['1×', '3×', '4×', '9×']);
    expect(part('app-select')!['value']).toBe('4');
    (fixture.componentInstance as unknown as {often: WritableSignal<number>}).often.set(9);
    fixture.detectChanges();
    expect(words(part('.plan'))).toBe('2 situations × 9 = 18 questions');
    begin();
    expect(tests.start).toHaveBeenCalledWith(expect.anything(), {mode: 'situations', runs: 9});
  });

  it('gives every situation what came of it, while the test runs', () => {
    const {begin, comes, rows, control, part, words} = open();
    // A long list, folded until there is something to see in it.
    expect([part('details')!['open'], words(part('summary'))]).toEqual([false, 'Situations (2)']);
    begin();
    expect(part('details')!['open']).toBe(true);
    const [hours, car, again] = [answer(), answer({situation: 1, right: false}), answer({run: 2})];
    comes({type: 'started', situations: 2, runs: 4, max_duration_s: 300, not_tested: []}, hours, car, again);
    expect(rows().map((row) => row['answers'])).toEqual([[hours, again], [car]]);
    expect(rows()[0]['enough']).toBe(4);
    expect(control()['progress']).toBe('3 of 8 answers');
    expect(control()['result']).toBe('');
    comes({type: 'finished', reason: 'time'});
    expect(control()['result']).toBe('Right in 2 of 3 answers.');
  });

  it('keeps a changed list with the voice, and the example it was made for', () => {
    const {begin, comes, call, edited, rows, control, words, part} = open();
    expect(words(part('.small'))).toBe(T.fromExample);
    begin();
    comes(answer(), answer({situation: 1}), {type: 'finished', reason: 'done'});
    call('edit', 1, {...CAR, handover: 'either'});
    expect(edited).toHaveBeenLastCalledWith({knows: {example: 'workshop-en'}, situations: [HOURS, {...CAR, handover: 'either'}]});
    // Only the changed one lost its answers: the others were asked just so.
    expect(rows().map((row) => (row['answers'] as unknown[]).length)).toEqual([1, 0]);
    expect(control()['changed']).toBe(false);
    expect(part('.small')).toBeNull();
    call('remove', 0);
    expect(edited).toHaveBeenLastCalledWith({knows: {example: 'workshop-en'}, situations: [{...CAR, handover: 'either'}]});
  });

  it('adds one, and keeps it as soon as it has its sentence', () => {
    const {call, says, part, edited, rows} = open();
    says(part('.add'), 'clicked');
    expect(rows()).toHaveLength(3);
    expect(rows()[2]['open']).toBe(true);
    expect(part('.add')!['disabled']).toBe(true);
    call('edit', 2, {say: '', handover: 'must', answer: 'Yes.'});
    expect(edited).not.toHaveBeenCalled();
    call('edit', 2, {...(rows()[2]['situation'] as VoiceSituation), say: 'Do you fix bicycles?'});
    expect(edited).toHaveBeenCalledWith({knows: {example: 'workshop-en'}, situations: [HOURS, CAR, {say: 'Do you fix bicycles?', handover: 'must', answer: 'Yes.'}]});
    expect(rows()).toHaveLength(3);
    expect(rows()[2]['open']).toBe(true);
    // One that never got a sentence goes when its fields are closed.
    says(part('.add'), 'clicked');
    call('show', 3, false);
    expect(rows()).toHaveLength(3);
    expect(edited).toHaveBeenCalledTimes(1);
  });

  it('gives back what a choice took away', () => {
    const own: VoiceTest = {knows: {example: 'workshop-en'}, situations: [CAR]};
    const {says, part, edited, rows, call} = open({...LIVE, test: own});
    expect(rows()).toHaveLength(1);
    says(part('.back'), 'clicked');
    expect(edited).toHaveBeenLastCalledWith(undefined);
    expect(rows()).toHaveLength(2);
    says(part('.undo'), 'clicked');
    expect(edited).toHaveBeenLastCalledWith(own);
    expect(part('.replaced')).toBeNull();
    // Own situations go along to an automation: there is nothing to give back.
    call('change', {...own, knows: {automation: 'auto-1'}});
    expect(part('.replaced')).toBeNull();
    call('change', {knows: {facts: 'Open.'}, situations: [CAR]});
    call('change', {knows: {automation: 'auto-1'}, situations: [CAR]});
    expect(part('.replaced')).not.toBeNull();
  });

  it('says that the result is of another voice', () => {
    const {begin, comes, control, live} = open();
    begin();
    comes(answer(), {type: 'finished', reason: 'done'});
    expect(control()['changed']).toBe(false);
    live({...LIVE, prompt: 'Lively.'});
    expect(control()['changed']).toBe(true);
  });

  it('shows a refusal at its situation and tells the form, until something is changed', () => {
    const {begin, refuse, refused, rows, part, call, control} = open();
    begin();
    refuse({field: 'live.test.situations[1].answer', message: 'is too long'});
    expect(refused.mock.calls).toEqual([[{field: 'live.test.situations[1].answer', message: 'is too long'}]]);
    expect(rows()[1]['errors']).toEqual({answer: 'is too long'});
    expect(rows()[1]['open']).toBe(true);
    expect(part('details')!['open']).toBe(true);
    expect(rows()[0]['errors']).toEqual({});
    call('edit', 1, {...CAR, answer: 'Yes.'});
    expect(rows()[1]['errors']).toEqual({});
    expect(control()['changed']).toBe(true);
    begin();
    refuse({code: 'voice_refused', field: 'live.test.knows.automation', message: 'It is not yours.'});
    expect(part('app-voice-test-knows')!['errors']).toEqual({knows: 'It is not yours.'});
  });

  it('has nothing to ask of an automation without situations', () => {
    const {control, part, words} = open({...LIVE, test: {knows: {automation: 'auto-1'}}});
    expect(part('details')!['open']).toBe(true);
    expect(control()['disabled']).toBe(true);
    expect(words(part('.none'))).toBe(T.none);
  });

  it('only shows them to somebody who may not change the voice, who can still try them', () => {
    const {control, part, rows} = open(LIVE, {readOnly: true});
    expect([part('.add'), part('.back'), part('.small')]).toEqual([null, null, null]);
    expect(rows()[0]['readOnly']).toBe(true);
    expect(control()['disabled']).toBe(false);
    TestBed.resetTestingModule();
    expect(open(LIVE, {disabled: true}).control()['disabled']).toBe(true);
  });

  it('says why GPT-Live has none, and still lets its talk know something', () => {
    const {part, root} = open({engine: {model: 'gpt-live-1.5'}});
    expect(root.textContent).toContain(T.gptLive);
    expect(part('app-voice-test-control')).toBeNull();
    expect(part('app-voice-situation')).toBeNull();
    expect(part('app-voice-test-knows')).not.toBeNull();
  });

  it('works with situations of its own when the examples could not be read', () => {
    const {part, says, tests, control, rows} = open({...LIVE, test: {knows: {facts: 'Open.'}, situations: [CAR]}}, {examples: throwError(() => new Error('502'))});
    expect(rows()).toHaveLength(1);
    expect(control()['disabled']).toBe(false);
    says(part('.retry'), 'clicked');
    expect(tests.examples).toHaveBeenCalledTimes(2);
  });

  it('ends with the form it stands in', () => {
    const {begin, fixture, close} = open();
    begin();
    fixture.destroy();
    expect(close).toHaveBeenCalledTimes(1);
  });
});

describe('VoiceSituationComponent', () => {
  function show(inputs: Record<string, unknown> = {}, locale = 'en') {
    const page = mount(VoiceSituationComponent, {
      situation: CAR, answers: [], tested: LIVE, enough: 3, tried: false, readOnly: false, errors: {}, open: false, ...inputs,
    }, {locale});
    const edited = vi.fn();
    page.fixture.componentInstance.edited.subscribe(edited);
    const component = page.fixture.componentInstance as unknown as Record<string, (...args: unknown[]) => unknown>;
    return {
      ...page, edited,
      call: (name: string, ...args: unknown[]) => {
        component[name].apply(page.fixture.componentInstance, args);
        page.fixture.detectChanges();
      },
      unfold: () => {
        page.signals['open'].set(true);
        page.fixture.detectChanges();
      },
      runs: () => page.parts('li').map((run) => ({
        marks: [...run.querySelectorAll('.marks > *')].map(page.words),
        why: [...run.querySelectorAll('.why')].map(page.words),
        said: [...run.querySelectorAll('dl > div')].map((each) => [page.words(each.querySelector('dt')), page.words(each.querySelector('dd'))]),
        remarks: [...run.querySelectorAll('.remark')].map(page.words),
      })),
    };
  }

  it('says how often it was right, and what was asked, said and passed on each time', () => {
    const {part, words, runs} = show({answers: [
      answer({got: 'handed_over', said: 'One moment.', request: 'Is the car ready?', relayed: 'It is ready from 16:20.', seconds: 1.36}),
      answer({run: 2, right: false, said: 'Yes, it is.', why: [{code: 'not_handed_over'}, {code: 'word_missing', word: '16:20|twenty past four'}]}),
      answer({run: 3, got: 'silent', right: false, said: '', why: [{code: 'said_nothing'}]}),
    ]});
    expect(words(part('.say'))).toBe('“Is my car ready?”');
    expect(words(part('.rule'))).toBe(T.rule.must);
    expect(words(part('.score'))).toBe('1 of 3 right');
    expect(part('.score')!['tone']).toBe('warning');
    expect(words(part('summary'))).toBe('Its answers (3)');
    expect(runs()).toEqual([
      {marks: ['Right', 'Asked the agent', '1.4 s'], why: [], remarks: [],
        said: [['Said', 'One moment.'], ['Asked the agent', 'Is the car ready?'], ['Then said', 'It is ready from 16:20.']]},
      {marks: ['Wrong', 'Answered by itself', '0.4 s'], why: ['It had to ask the agent.', 'Missing: 16:20 or twenty past four'], remarks: [], said: [['Said', 'Yes, it is.']]},
      {marks: ['Wrong', 'Said nothing', '0.4 s'], why: ['It said nothing.'], remarks: [], said: []},
    ]);
  });

  it('marks what the model forgot and SRW asked for it', () => {
    const {part, words, runs} = show({answers: [1, 2, 3].map((run) =>
      answer({run, got: 'handed_over', request: 'Is my car ready?', said: 'Let me look.', repaired: run !== 2, remarks: ['two_holding_sentences', 'of_a_newer_gateway']}))});
    expect(words(part('.score'))).toBe('3 of 3 right');
    // Right, but not a voice to rely on.
    expect(part('.score')!['tone']).toBe('warning');
    expect(words(part('.forgot'))).toBe('Forgot to ask: 2×');
    expect(runs()[0].marks).toEqual(['Right', 'Asked the agent', 'Forgot to ask', '0.4 s']);
    expect(runs()[0].remarks).toEqual([T.repairedWhy, T.remark.two_holding_sentences]);
    expect(runs()[1].marks).toEqual(['Right', 'Asked the agent', '0.4 s']);
  });

  it('does not count what the model did not answer, and says what is wrong with it', () => {
    const {part, words, runs} = show({answers: [answer({got: 'failed', right: null, kind: 'no_balance', said: undefined, why: undefined})]});
    expect(part('.score')).toBeNull();
    expect(words(part('.unanswered'))).toBe('1 without an answer');
    expect(runs()[0]).toMatchObject({marks: ['No answer', '0.4 s'], why: [`${TEST.failed.no_balance.replace('{{model}}', 'gemma-lake')} ${TEST.todo.no_balance}`]});
  });

  it('in German', () => {
    const {part, words, runs} = show({situation: HOURS, answers: [answer({right: false, asked_back: true, why: [{code: 'word_said', word: 'zu|geschlossen'}]})]}, 'de-DE');
    expect(words(part('.say'))).toBe('„When do you open?“');
    expect(words(part('.score'))).toBe('0 von 1 richtig');
    expect(runs()[0]).toMatchObject({marks: ['Falsch', 'Hat selbst geantwortet', 'Hat nachgefragt', '0,4 s'], why: ['Darf nicht gesagt werden: zu oder geschlossen']});
  });

  it('is changed field by field, and always keeps a sentence', () => {
    const {call, edited, part, unfold} = show();
    expect(part('.fields')).toBeNull();
    unfold();
    expect(part('app-textarea')!['value']).toBe('Is my car ready?');
    call('say', '  Is it done? ');
    expect(edited).toHaveBeenLastCalledWith({...CAR, say: 'Is it done?'});
    call('say', '  ');
    expect(edited).toHaveBeenCalledTimes(1);
    expect(part('app-form-field')!['error']).toBe(T.field.sayNeeded);
    call('setWords', 'must_say', '16:20 | twenty past four\n\nready');
    expect(edited).toHaveBeenLastCalledWith({...CAR, must_say: ['16:20|twenty past four', 'ready']});
    call('setWords', 'must_say', ' ');
    expect(edited).toHaveBeenLastCalledWith({say: CAR.say, handover: 'must', answer: 'From 16:20.'});
  });

  it('shows a refusal at its field', () => {
    const {parts, unfold} = show({errors: {must_say: 'has no word in it'}});
    unfold();
    expect(parts('app-form-field').map((field) => field['error'])).toEqual(['', '', '', 'has no word in it', '']);
  });

  it('says that it was not tried since it was changed', () => {
    const {part, words} = show({tried: true});
    expect(words(part('.untried'))).toBe(T.untried);
  });
});

describe('VoiceTestKnowsComponent', () => {
  function show(test: VoiceTest | undefined, {language = 'en', locale = 'en'} = {}) {
    const mine = {automations: signal([{id: 'auto-7', name: 'Front desk', trigger_type: 'live'}, {id: 'auto-8', name: 'Every night', trigger_type: 'cron'}]), loadMine: vi.fn()};
    const page = mount(VoiceTestKnowsComponent, {
      test, plan: planOf(test, SHIPPED.examples, language), examples: SHIPPED.examples, language, readOnly: false, errors: {},
    }, {locale, providers: [{provide: AutomationsService, useValue: mine}]});
    const edited = vi.fn();
    page.fixture.componentInstance.edited.subscribe(edited);
    const component = page.fixture.componentInstance as unknown as Record<string, (...args: unknown[]) => unknown>;
    return {...page, mine, edited, choose: (key: string) => component['choose'].call(page.fixture.componentInstance, key)};
  }

  it('offers the examples, the live automations of the person, and texts of their own', () => {
    const {part, parts, words, mine} = show(undefined);
    expect(mine.loadMine).toHaveBeenCalled();
    expect(parts('option').map(words)).toEqual([
      'Example: Gate Workshop (English)', 'Example: Werkstatt am Tor (German)', 'My live automation: Front desk', 'Texts of my own',
    ]);
    expect(part('app-select')!['value']).toBe('example:workshop-en');
    expect(parts('dd').map(words)).toEqual(['Friendly.', '- Open from 7:40.']);
    expect(part('app-textarea')).toBeNull();
  });

  it('changes the source', () => {
    const {choose, edited} = show(undefined);
    choose('example:workshop-en');
    expect(edited).not.toHaveBeenCalled();
    choose('example:werkstatt-de');
    expect(edited).toHaveBeenLastCalledWith({knows: {example: 'werkstatt-de'}});
    choose('automation:auto-7');
    expect(edited).toHaveBeenLastCalledWith({knows: {automation: 'auto-7'}});
    choose('own');
    expect(edited).toHaveBeenLastCalledWith(SHIPPED.examples[0].test);
  });

  it('names what is stored and not there any more', () => {
    const {part, parts, words} = show({knows: {automation: 'auto-1'}, answer: 'Later.', answers: [{keywords: ['rent'], answer: 'Friday.'}]});
    expect(part('app-select')!['value']).toBe('automation:auto-1');
    expect(parts('option').map(words).at(-1)).toBe('Not available: auto-1');
    expect(part('app-textarea')!['value']).toBe('Later.');
    expect(words(part('p'))).toContain('Also stored: 1 prepared answers');
  });

  it('writes its own texts one by one', () => {
    const test: VoiceTest = {knows: {facts: 'Open.', greeting: 'Hello.'}, situations: [CAR]};
    const {fixture, parts} = show(test);
    expect(parts('app-textarea').map((field) => field['value'])).toEqual(['', 'Open.', 'Hello.', '']);
    const component = fixture.componentInstance as unknown as Record<string, (...args: unknown[]) => unknown>;
    expect(component['withTexts']('greeting', ' ')).toEqual({knows: {facts: 'Open.'}, situations: [CAR]});
    expect(component['withAnswer'](' Later. ')).toEqual({...test, answer: 'Later.'});
  });
});

describe('VoiceTestControlComponent', () => {
  function show(run: VoiceTestRun | null, {running = false, talk = null as {automationId: string | null} | null, ...inputs}: Record<string, unknown> & {running?: boolean; talk?: {automationId: string | null} | null} = {}, locale = 'en') {
    const page = mount(VoiceTestControlComponent, {run, start: 'Try', again: 'Try again', disabled: false, progress: '', result: '', changed: false, ...inputs}, {
      locale, providers: [
        {provide: VoiceTestService, useValue: {running: signal(running)}},
        {provide: LiveTalkService, useValue: {talk: signal(talk), active: signal(!!talk)}},
      ],
    });
    const began = vi.fn();
    page.fixture.componentInstance.began.subscribe(began);
    return {...page, began};
  }

  it('starts, shows how far it is, and stops', () => {
    const close = vi.fn();
    const {part, words, says, began} = show(null);
    expect(words(part('.begin'))).toBe('Try');
    says(part('.begin'), 'clicked');
    expect(began).toHaveBeenCalledTimes(1);
    TestBed.resetTestingModule();
    const page = show(new VoiceTestRun(LIVE, close), {progress: '3 of 8 answers', running: true});
    expect(page.words(page.part('.progress'))).toBe('3 of 8 answers');
    expect(page.part('.begin')).toBeNull();
    page.says(page.part('.end'), 'clicked');
    expect(close).toHaveBeenCalled();
    expect(page.words(page.part('.ended'))).toBe(TEST.ended.here);
    expect(page.words(page.part('.waits'))).toBe(TEST.otherRuns);  // the double here never ends
  });

  it('waits for the other test, and for a talk with the draft', () => {
    let page = show(null, {running: true});
    expect([page.part('.begin')!['disabled'], page.words(page.part('.waits'))]).toEqual([true, TEST.otherRuns]);
    TestBed.resetTestingModule();
    page = show(null, {talk: {automationId: null}});
    expect([page.part('.begin')!['disabled'], page.words(page.part('.waits'))]).toEqual([true, TEST.talkOn]);
    TestBed.resetTestingModule();
    // A call to a live job is another voice's business; the server knows whether there is room.
    expect(show(null, {talk: {automationId: 'auto-1'}}).part('.begin')!['disabled']).toBe(false);
  });

  const ended = (...lines: VoiceTestLine[]) => {
    const run = new VoiceTestRun(LIVE, vi.fn());
    lines.forEach((line) => run.take(line));
    return run;
  };

  it('says how it ended, what came of it, and what it says nothing about', () => {
    const started: VoiceTestLine = {type: 'started', max_duration_s: 300, not_tested: ['hearing', 'speed', 'sound', 'of_a_newer_gateway']};
    let page = show(ended(started, {type: 'finished', reason: 'done'}), {result: 'Right in 7 of 8 answers.'});
    expect(page.words(page.part('.begin'))).toBe('Try again');
    expect(page.part('.ended')).toBeNull();
    expect(page.words(page.part('.result'))).toBe('Right in 7 of 8 answers.');
    expect(page.words(page.part('.not-tested'))).toBe('Not tested here: whether it understands people, how fast it is, and how it sounds.');
    TestBed.resetTestingModule();
    page = show(ended(started, {type: 'finished', reason: 'call'}), {result: '3 von 4 Antworten waren richtig.'}, 'de-DE');
    expect(page.parts('[role=status] p').map(page.words)).toEqual([de.voicePipelines.test.ended.call, '3 von 4 Antworten waren richtig.']);
    expect(page.words(page.part('.not-tested'))).toBe('Hier nicht getestet: ob sie Menschen versteht, wie schnell sie ist und wie sie klingt.');
  });

  it('says whose request failed when the voice did', () => {
    const {part, words} = show(ended({type: 'finished', reason: 'voice_failed', kind: 'key_refused', stage: 'llm'}));
    expect(words(part('.ended'))).toBe(`${TEST.ended.voice_failed} The server of gemma-lake refused the key. ${TEST.todo.key_refused}`);
  });

  it('says why it did not begin, until the form is changed', () => {
    const refusals: [VoiceTestRefusal, string][] = [
      [{code: 'test_running', message: 'One at a time.'}, TEST.refused.test_running],
      [{code: 'voice_refused', message: 'There is no such voice.', field: 'live.engine.voice'}, 'There is no such voice.'],
      // It stands at its field; here a person only learns where to look.
      [{message: 'must not be empty', field: 'live.test.situations[1].say'}, TEST.refused.marked],
      [{}, TEST.refused.unknown],
    ];
    for (const [refusal, text] of refusals) {
      const run = new VoiceTestRun(LIVE, vi.fn());
      run.refuse(refusal);
      const {part, words, signals, fixture} = show(run);
      expect(words(part('[role=alert]'))).toBe(text);
      signals['changed'].set(true);
      fixture.detectChanges();
      expect(part('[role=alert]')).toBeNull();
      expect(part('.changed')).toBeNull();
      TestBed.resetTestingModule();
    }
  });

  it('says that the form is not what was tested', () => {
    const {part, words} = show(ended({type: 'finished', reason: 'done'}), {changed: true});
    expect(words(part('.changed'))).toBe(TEST.changed);
  });
});
