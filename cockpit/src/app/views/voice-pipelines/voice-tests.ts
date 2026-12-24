/** What a voice is tried out with and what came of it, without the page
 *  (browser_live_talk.md §4.11 step 3). */
import {VoiceChoices, VoiceLive, hasStages} from '../../core/models/voice.model';
import {VoiceSituation, VoiceTest, VoiceTestAnswer, VoiceTestExample, VoiceTestKnows} from '../../core/models/voice-test.model';

/** What the page shows and a test asks: the voice's own, filled up from an example. */
export interface VoiceTestPlan {
  /** Where the assistant's knowledge comes from. */
  knows: 'example' | 'automation' | 'own';
  example: VoiceTestExample | null;
  situations: readonly VoiceSituation[];
  /** The situations are the voice's own. */
  own: boolean;
}

/** As the server reads it (`services/live/tryout.py::_what_it_knows`): a voice that
 *  names nothing gets the example in its language, an example brings its situations. */
export function planOf(test: VoiceTest | undefined, examples: readonly VoiceTestExample[], language: string): VoiceTestPlan {
  const {automation, example: named, ...texts} = test?.knows ?? {};
  const own = !!test?.situations?.length;
  if (automation || Object.keys(texts).length) {
    return {knows: automation ? 'automation' : 'own', example: null, situations: test?.situations ?? [], own};
  }
  const example = named
    ? examples.find(({name}) => name === named) ?? null
    : examples.find((each) => each.language === language) ?? examples[0] ?? null;
  return {knows: 'example', example, situations: own ? test!.situations! : example?.test.situations ?? [], own};
}

/** The same test with other situations. They stay with the example they were made for. */
export function withSituations(test: VoiceTest | undefined, plan: VoiceTestPlan, situations: readonly VoiceSituation[]): VoiceTest | undefined {
  const {situations: _, ...rest} = test ?? {};
  if (situations.length && plan.example) rest.knows = {example: plan.example.name};
  return stored({...rest, ...(situations.length && {situations: [...situations]})});
}

/** An example with its own situations. `standard`: the plan of a voice that names nothing. */
export function shownExample(test: VoiceTest | undefined, name: string, standard: VoiceTestPlan): VoiceTest | undefined {
  const {situations: _, knows: __, ...rest} = test ?? {};
  return stored(name === standard.example?.name ? rest : {...rest, knows: {example: name}});
}

/** Another source of what the assistant knows. Own texts begin with the example that stands there. */
export function knowing(source: 'own' | {automation: string}, test: VoiceTest | undefined, plan: VoiceTestPlan): VoiceTest {
  const {knows: _, ...rest} = test ?? {};
  if (source !== 'own') return {...rest, knows: source};
  const example = structuredClone(plan.example?.test ?? {});
  return {...example, ...rest, knows: example.knows ?? {facts: ''}};
}

/** The same test with other texts of its own; an empty one is left out, but one has to stay. */
export function withTexts(test: VoiceTest, change: Pick<VoiceTestKnows, 'persona' | 'facts' | 'greeting'>): VoiceTest {
  const texts = Object.entries({...test.knows, ...change}).filter(([, text]) => text?.trim());
  return {...test, knows: texts.length ? Object.fromEntries(texts) : {facts: ''}};
}

const stored = (test: VoiceTest): VoiceTest | undefined => (Object.keys(test).length ? test : undefined);

/** The draft with the example that stands on the page, so that a test knows no other one. */
export function withKnows(live: VoiceLive, {example}: VoiceTestPlan): VoiceLive {
  const test = live.test as VoiceTest | undefined;
  return !example || test?.knows?.example ? live : {...live, test: {...test, knows: {example: example.name}}};
}

/** The same with the situations that stand there. */
export function withTest(live: VoiceLive, plan: VoiceTestPlan): VoiceLive {
  const known = withKnows(live, plan);
  return {...known, test: {...known.test, situations: [...plan.situations]}};
}

/** What a voice speaks, as far as the page knows it. GPT-Live answers in the language it is spoken to. */
export function languageOf({engine}: VoiceLive, choices: VoiceChoices | null): string | null {
  const speaks = hasStages(engine)
    ? engine['language'] ?? choices?.engine.properties?.['language']?.default
    : choices?.gateways.flatMap(({models}) => models).find(({id}) => id === engine.model)?.engine?.['language'];
  return typeof speaks === 'string' ? speaks : null;
}

/** Whether two drafts differ in more than their situations. */
export function sameVoice(one: VoiceLive, other: VoiceLive): boolean {
  const parts = ({engine, prompt, test}: VoiceLive) => {
    const {knows, answers, answer} = (test ?? {}) as VoiceTest;
    return JSON.stringify([engine, prompt, knows, answers, answer]);
  };
  return parts(one) === parts(other);
}

/** What was asked, for each situation that stands there now. A result belongs to
 *  what was tested, so a situation that was changed since has none. */
export function answersOf(
  situations: readonly VoiceSituation[], tested: readonly VoiceSituation[], answers: readonly VoiceTestAnswer[],
): VoiceTestAnswer[][] {
  const known = tested.map((situation) => JSON.stringify(situation));
  return situations.map((situation) => {
    const at = known.indexOf(JSON.stringify(situation));
    if (at < 0) return [];
    known[at] = '';
    return answers.filter((answer) => answer.situation === at);
  });
}

export interface VoiceScore {
  right: number;
  judged: number;
  /** The talking model gave no answer. */
  failed: number;
  repaired: number;
  tone: 'neutral' | 'success' | 'warning' | 'danger';
}

/** `enough`: from how many runs on "always right" says something. A voice that is
 *  right four times out of five passes a single run just as well. */
export function scoreOf(answers: readonly VoiceTestAnswer[], enough: number): VoiceScore {
  const count = (which: (answer: VoiceTestAnswer) => unknown) => answers.filter(which).length;
  const [right, judged, repaired] = [count(({right}) => right), count(({right}) => right !== null), count(({repaired}) => repaired)];
  let tone: VoiceScore['tone'] = 'neutral';
  if (judged && !right) tone = 'danger';
  else if (right < judged || repaired) tone = 'warning';
  else if (judged >= enough) tone = 'success';
  return {right, judged, failed: answers.length - judged, repaired, tone};
}

/** `["a|b", "c"]` as a person writes it: one in a line. */
export const toLines = (words: readonly string[] | undefined): string => (words ?? []).map((word) => word.split('|').join(' | ')).join('\n');

/** Only what can be found in an answer: something with a letter or a number. */
export function fromLines(text: string): string[] {
  return text.split('\n')
    .map((line) => line.split('|').map((word) => word.trim()).filter((word) => /[\p{L}\p{N}]/u.test(word)).join('|'))
    .filter(Boolean);
}

/** Where on the page a refusal is shown: `live.test.situations[2].say`. Null: not here. */
export function refusedAt(field: string | undefined): {situation?: number; part: string} | null {
  const [, path] = /^live\.test\.(.+)$/.exec(field ?? '') ?? [];
  if (!path) return null;
  const [, situation, part] = /^situations\[(\d+)\](?:\.(\w+))?/.exec(path) ?? [];
  if (situation) return {situation: Number(situation), part: part ?? 'say'};
  const text = /^knows\.(persona|facts|greeting)/.exec(path)?.[1];
  return {part: text ?? /^\w+/.exec(path)![0]};
}
