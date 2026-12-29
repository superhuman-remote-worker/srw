import {describe, expect, it} from 'vitest';
import {VoiceTest, VoiceTestAnswer, VoiceTestExample} from '../../core/models/voice-test.model';
import fixture from '../../core/models/fixtures/voice-models.json';
import {OwnVoiceEngine, VoiceChoices, VoiceLive} from '../../core/models/voice.model';
import {
  answersOf, fromLines, knowing, languageOf, planOf, refusedAt, sameVoice, scoreOf, shownExample, toLines, withKnows, withSituations, withTest,
} from './voice-tests';

const GERMAN: VoiceTestExample = {
  name: 'werkstatt-de', title: 'Werkstatt am Tor', language: 'de',
  test: {
    knows: {persona: 'Freundlich.', facts: '- Offen ab 7:40 Uhr.', greeting: 'Guten Tag.'},
    situations: [{say: 'Ab wann sind Sie da?', handover: 'must_not', must_say: ['7:40']}],
    answer: 'Dazu liegt nichts vor.',
  },
};
const ENGLISH: VoiceTestExample = {
  name: 'workshop-en', title: 'Gate Workshop', language: 'en',
  test: {knows: {facts: '- Open from 7:40.'}, situations: [{say: 'When do you open?', handover: 'must_not'}, {say: 'Is my car ready?', handover: 'must'}]},
};
const EXAMPLES = [GERMAN, ENGLISH];
const OWN = [{say: 'Do you fix bicycles?', handover: 'must' as const}];
const LIVE: VoiceLive = {engine: {model: 'cascade-lobby'}, prompt: 'Calm.'};
const run = (situation: number, change: Partial<VoiceTestAnswer> = {}): VoiceTestAnswer =>
  ({type: 'run', situation, run: 1, got: 'answered', right: true, seconds: 0.5, ...change});

describe('what a voice is tried out with', () => {
  it('is the example in its language, until it has something of its own', () => {
    expect(planOf(undefined, EXAMPLES, 'en')).toEqual({knows: 'example', example: ENGLISH, situations: ENGLISH.test.situations, own: false});
    expect(planOf({situations: [], knows: {}}, EXAMPLES, 'de').example).toBe(GERMAN);
    // A language no example speaks gets the first one, as something to begin with.
    expect(planOf(undefined, EXAMPLES, 'fr').example).toBe(GERMAN);
    expect(planOf({knows: {example: 'werkstatt-de'}}, EXAMPLES, 'en').example).toBe(GERMAN);
    expect(planOf({knows: {example: 'werkstatt-de'}, situations: OWN}, EXAMPLES, 'en')).toEqual({knows: 'example', example: GERMAN, situations: OWN, own: true});
  });

  it('is asked with the words of an automation or of its own, and then brings no situations', () => {
    expect(planOf({knows: {automation: 'auto-1'}}, EXAMPLES, 'en')).toEqual({knows: 'automation', example: null, situations: [], own: false});
    expect(planOf({knows: {facts: 'Open.'}, situations: OWN}, EXAMPLES, 'en')).toEqual({knows: 'own', example: null, situations: OWN, own: true});
    // An example of another version of SRW.
    expect(planOf({knows: {example: 'gone'}}, EXAMPLES, 'en')).toEqual({knows: 'example', example: null, situations: [], own: false});
  });

  it('keeps the example a changed list belongs to', () => {
    const plan = planOf(undefined, EXAMPLES, 'en');
    expect(withSituations(undefined, plan, OWN)).toEqual({knows: {example: 'workshop-en'}, situations: OWN});
    const own: VoiceTest = {knows: {facts: 'Open.'}, situations: OWN, answer: 'Later.'};
    expect(withSituations(own, planOf(own, EXAMPLES, 'en'), [])).toEqual({knows: {facts: 'Open.'}, answer: 'Later.'});
  });

  it('goes back to the example: nothing of its own is left to store', () => {
    const own: VoiceTest = {knows: {example: 'workshop-en'}, situations: OWN};
    expect(shownExample(own, 'workshop-en', planOf(undefined, EXAMPLES, 'en'))).toBeUndefined();
    expect(shownExample(own, 'werkstatt-de', planOf(undefined, EXAMPLES, 'en'))).toEqual({knows: {example: 'werkstatt-de'}});
    expect(shownExample({...own, answer: 'Later.'}, 'workshop-en', planOf(undefined, EXAMPLES, 'en'))).toEqual({answer: 'Later.'});
  });

  it('begins texts of its own with those of the example that stands there', () => {
    const plan = planOf(undefined, EXAMPLES, 'de');
    const own = knowing('own', undefined, plan);
    expect(own).toEqual(GERMAN.test);
    own.situations![0].say = 'changed';
    expect(GERMAN.test.situations![0].say).toBe('Ab wann sind Sie da?');
    // From an automation there is nothing to begin with, but the list stays.
    const automation: VoiceTest = {knows: {automation: 'auto-1'}, situations: OWN};
    expect(knowing('own', automation, planOf(automation, EXAMPLES, 'de'))).toEqual({knows: {facts: ''}, situations: OWN});
  });

  it('gives an automation only the situations that are its own', () => {
    expect(knowing({automation: 'auto-7'}, undefined, planOf(undefined, EXAMPLES, 'de'))).toEqual({knows: {automation: 'auto-7'}});
    expect(knowing({automation: 'auto-7'}, {situations: OWN}, planOf({situations: OWN}, EXAMPLES, 'de')))
      .toEqual({knows: {automation: 'auto-7'}, situations: OWN});
  });

  it('is sent as it stands on the page', () => {
    // The server would look for the example itself; it must not find another one.
    expect(withTest(LIVE, planOf(undefined, EXAMPLES, 'en')))
      .toEqual({...LIVE, test: {knows: {example: 'workshop-en'}, situations: ENGLISH.test.situations}});
    // A talk with the draft needs to know the same, and no situations.
    expect(withKnows(LIVE, planOf(undefined, EXAMPLES, 'en'))).toEqual({...LIVE, test: {knows: {example: 'workshop-en'}}});
    const named = {...LIVE, test: {knows: {example: 'werkstatt-de'}}};
    expect(withKnows(named, planOf(named.test, EXAMPLES, 'en'))).toBe(named);
    const live = {...LIVE, test: {knows: {automation: 'auto-1'}, situations: OWN, answer: 'Later.'}};
    expect(withTest(live, planOf(live.test, EXAMPLES, 'en'))).toEqual(live);
  });
});

describe('the language of a voice', () => {
  const choices = structuredClone(fixture) as unknown as VoiceChoices;
  const installed = choices.gateways.flatMap(({models}) => models)[0];

  it('is what it is set to, else the one that counts, else what the installed voice speaks', () => {
    const stages = {stt: {model: 'a'}, llm: {model: 'b'}, tts: {model: 'c'}} as unknown as OwnVoiceEngine;
    expect(languageOf({engine: {...stages, language: 'fr'}}, choices)).toBe('fr');
    expect(languageOf({engine: stages}, choices)).toBe(choices.engine.properties!['language'].default);
    installed.engine!['language'] = 'nl';
    expect(languageOf({engine: {model: installed.id}}, choices)).toBe('nl');
    expect(languageOf({engine: {model: installed.id}}, null)).toBeNull();
    expect(languageOf({engine: {model: 'gpt-live-1.1'}}, choices)).toBeNull();
  });
});

describe('the words of a situation', () => {
  it('stand one in a line, with | for either', () => {
    expect(toLines(['7:40|twenty to eight', 'open'])).toBe('7:40 | twenty to eight\nopen');
    expect(toLines(undefined)).toBe('');
    expect(fromLines(' 7:40 |  twenty to eight\n\n | \nöffnet|\n')).toEqual(['7:40|twenty to eight', 'öffnet']);
    // What nobody could find in an answer: the server refuses it.
    expect(fromLines('!\n…|–')).toEqual([]);
  });
});

describe('results', () => {
  const [first, second] = ENGLISH.test.situations!;

  it('belong to the situation that was tested, wherever it stands now', () => {
    const [a, b, again] = [run(0), run(1), run(0, {run: 2})];
    expect(answersOf([first, second], [first, second], [a, b, again])).toEqual([[a, again], [b]]);
    expect(answersOf([second, first], [first, second], [a, b, again])).toEqual([[b], [a, again]]);
    // A changed situation was not tried yet.
    expect(answersOf([{...first, handover: 'must'}, second], [first, second], [a, b])).toEqual([[], [b]]);
    // Of two that are alike, each has its own.
    expect(answersOf([first, first], [first, first], [a, b])).toEqual([[a], [b]]);
    expect(answersOf([first, first], [first], [a])).toEqual([[a], []]);
  });

  it('count what was judged; what the model did not answer is no mistake', () => {
    const runs = [run(0), run(0, {right: false}), run(0, {repaired: true}), run(0, {right: null, got: 'failed'})];
    expect(scoreOf(runs, 3)).toEqual({right: 2, judged: 3, failed: 1, repaired: 1, tone: 'warning'});
    expect(scoreOf([], 5)).toEqual({right: 0, judged: 0, failed: 0, repaired: 0, tone: 'neutral'});
    expect(scoreOf([run(0, {right: false}), run(0, {right: false})], 5).tone).toBe('danger');
  });

  it('are green only from as many runs as SRW asks for', () => {
    expect(scoreOf([run(0), run(0)], 3).tone).toBe('neutral');
    expect(scoreOf([run(0), run(0), run(0)], 3).tone).toBe('success');
    expect(scoreOf([run(0), run(0), run(0, {repaired: true})], 3).tone).toBe('warning');
  });

  it('are out of date when the voice or what it knows has changed', () => {
    const tested = withTest(LIVE, planOf(undefined, EXAMPLES, 'en'));
    expect(sameVoice(tested, {...tested, test: {...tested.test, situations: []}})).toBe(true);
    // Changing one of the example's situations names the example it was made for.
    const edited = withSituations(undefined, planOf(undefined, EXAMPLES, 'en'), OWN);
    expect(sameVoice(tested, withTest({...LIVE, test: edited}, planOf(edited, EXAMPLES, 'en')))).toBe(true);
    expect(sameVoice(tested, {...tested, prompt: 'Lively.'})).toBe(false);
    expect(sameVoice(tested, {...tested, engine: {model: 'cascade-attic'}})).toBe(false);
    expect(sameVoice(tested, {...tested, test: {...tested.test, knows: {example: 'werkstatt-de'}}})).toBe(false);
  });
});

describe('where a refusal belongs', () => {
  it.each([
    ['live.test.situations[2].must_say[0]', {situation: 2, part: 'must_say'}],
    ['live.test.situations[11]', {situation: 11, part: 'say'}],
    ['live.test.situations', {part: 'situations'}],
    ['live.test.knows.automation', {part: 'knows'}],
    ['live.test.knows.facts', {part: 'facts'}],
    ['live.test.knows', {part: 'knows'}],
    ['live.test.answer', {part: 'answer'}],
    ['live.engine.llm.model', null],
    [undefined, null],
  ])('%s', (field, at) => expect(refusedAt(field)).toEqual(at));
});
