import {describe, expect, it} from 'vitest';
import fixture from '../../core/models/fixtures/voice-models.json';
import {VoiceChoices, VoiceModel} from '../../core/models/voice.model';
import {
  VoiceDraft, countsUnset, draftProblems, drawnPaths, knownVoices, linesOf, modelOf, noRoom, ownVoices, problemOf, refusedAmong,
  settingsSet, stageSettings, talkSettings, valueAt, withModel, withValue,
} from './voice-stages';

/** An answer of the real route (`tests/test_cockpit_voice_form.py` makes it). */
const CHOICES = fixture as unknown as VoiceChoices;
const [GEMMA, QWEN] = ['gemma-4-12b-it', 'qwen-3.8-27b'];
const FULL: VoiceDraft = {
  language: 'en', stt: {model: 'scribe_v3'}, llm: {model: GEMMA}, tts: {model: 'eleven_multilingual_v2', voice: 'EXAVITQu4vr4xnSDxMaL'},
};
const setting = (draft: VoiceDraft, path: string) =>
  [...(['stt', 'llm', 'tts'] as const).flatMap((stage) => stageSettings(CHOICES, stage, draft)), ...talkSettings(CHOICES)]
    .find((each) => each.path === path)!;
const names = (draft: VoiceDraft, stage: 'stt' | 'llm' | 'tts', advanced: boolean) =>
  stageSettings(CHOICES, stage, draft).filter((each) => each.advanced === advanced).map(({name}) => name);

describe('the settings of a stage', () => {
  it('follow the format of its model, with the ones a person changes often first', () => {
    expect(names(FULL, 'llm', false)).toEqual(['temperature', 'max_output_tokens']);
    expect(names(FULL, 'llm', true)).toEqual(['thinking', 'top_p', 'top_k']);
    expect(names(FULL, 'tts', false)).toEqual(['stability', 'similarity_boost', 'speed', 'style']);
    expect(names({tts: {model: 'kokoro-82m'}}, 'tts', false)).toEqual(['speed', 'instructions']);
    expect(names(FULL, 'stt', false)).toEqual(['keyterms', 'no_verbatim']);
    expect(names({stt: {model: 'gpt-transcribe'}}, 'stt', false)).toEqual(['prompt', 'keywords']);
  });

  it('are none without a model or for one that is not offered', () => {
    expect(stageSettings(CHOICES, 'llm', {})).toEqual([]);
    expect(stageSettings(CHOICES, 'llm', {llm: {model: 'gone', temperature: 1}})).toEqual([]);
  });

  it('stand where the server stores them', () => {
    expect(setting(FULL, 'llm.temperature').texts).toBe('llm.temperature');
    expect(setting(FULL, 'tts.settings.speed').texts).toBe('tts.speed');
    expect(setting(FULL, 'turn.smart_turn').texts).toBe('talk.smart_turn');
    expect(setting(FULL, 'filler').node.maxLength).toBe(80);
  });
});

describe('a value', () => {
  it('is set and taken out without leaving an empty part, and the draft before stays as it was', () => {
    const set = withValue(FULL, 'tts.settings.speed', 0.93);
    expect(valueAt(set, 'tts.settings.speed')).toBe(0.93);
    expect(FULL.tts).not.toHaveProperty('settings');
    expect(withValue(set, 'tts.settings.speed', undefined)).toEqual(FULL);
    expect(withValue(FULL, 'turn.smart_turn', false)['turn']).toEqual({smart_turn: false});
    expect(withValue(FULL, 'turn.smart_turn', undefined)).toEqual(FULL);
  });

  it('that is not set is what the model has, else what SRW does, else unknown', () => {
    const unset = (path: string, draft = FULL) => countsUnset(CHOICES, draft, setting(draft, path));
    expect(unset('llm.temperature')).toBe(0.3);
    expect(unset('llm.thinking')).toBe('off');
    expect(unset('tts.settings.speed')).toBeUndefined();
    expect(unset('turn.smart_turn_stop_secs')).toBe(2);
    expect(unset('filler')).toBe('One moment.');
    expect(unset('filler', {...FULL, language: 'de'})).toBe(CHOICES.sentences['de']['filler']);
    // The voice of nobody's choice speaks German.
    expect(unset('failed_turn', {...FULL, language: undefined})).toBe(CHOICES.sentences['de']['failed_turn']);
  });
});

describe('another model', () => {
  const before: VoiceDraft = {
    ...FULL, llm: {model: GEMMA, temperature: 0.9, top_k: 11},
    tts: {model: 'eleven_multilingual_v2', voice: 'v-41', voice_label: 'Alma', settings: {speed: 0.93, style: 0.2}},
  };

  it('starts without the settings of the one before, and leaves the other stages alone', () => {
    const next = withModel(CHOICES, before, 'llm', QWEN);
    expect(next).toEqual({...before, llm: {model: QWEN}});
    expect(settingsSet(before.llm) - settingsSet(next.llm)).toBe(2);
    expect(withModel(CHOICES, before, 'llm', GEMMA)).toBe(before);
  });

  it('keeps a voice where the new model has it too', () => {
    expect(withModel(CHOICES, before, 'tts', 'eleven_v4_turbo').tts).toEqual({model: 'eleven_v4_turbo', voice: 'v-41', voice_label: 'Alma'});
    expect(withModel(CHOICES, before, 'tts', 'kokoro-82m').tts).toEqual({model: 'kokoro-82m'});
    const kokoro: VoiceDraft = {...FULL, tts: {model: 'house-voices', voice: 'af_heart'}};
    expect(withModel(CHOICES, kokoro, 'tts', 'kokoro-82m').tts).toEqual({model: 'kokoro-82m', voice: 'af_heart'});
    expect(settingsSet(before.tts)).toBe(3);
  });
});

describe('what a save cannot be asked for', () => {
  it('names the stages without a model', () => {
    expect(draftProblems(CHOICES, {language: 'en'})).toEqual({
      'stt.model': {reason: 'required'}, 'llm.model': {reason: 'required'}, 'tts.model': {reason: 'required'},
    });
    expect(draftProblems(CHOICES, FULL)).toEqual({});
  });

  it('wants a voice only of ElevenLabs, and only where the model has none', () => {
    expect(draftProblems(CHOICES, {...FULL, tts: {model: 'eleven_v4_turbo'}})).toEqual({'tts.voice': {reason: 'required'}});
    expect(draftProblems(CHOICES, {...FULL, tts: {model: 'eleven_multilingual_v2'}})).toEqual({});
    expect(draftProblems(CHOICES, {...FULL, tts: {model: 'kokoro-82m'}})).toEqual({});
  });

  it('knows the ranges and lengths, and the line of a list', () => {
    const wrong = withValue(withValue(FULL, 'tts.settings.speed', 1.3), 'hold_phrases', ['One moment', 'x'.repeat(81)]);
    expect(draftProblems(CHOICES, wrong)).toEqual({
      'tts.settings.speed': {reason: 'out_of_range', min: 0.7, max: 1.2},
      hold_phrases: {reason: 'too_long', max: 80, line: 2},
    });
    expect(problemOf(setting(FULL, 'llm.max_output_tokens').node, 16.5)).toMatchObject({reason: 'not_whole'});
    expect(problemOf(setting(FULL, 'llm.top_k').node, -1)).toEqual({reason: 'out_of_range', min: 0});
    expect(problemOf(setting(FULL, 'llm.top_k').node, undefined)).toBeNull();
    // Empty on purpose: the voice says nothing there.
    expect(problemOf(setting(FULL, 'filler').node, '')).toBeNull();
  });

  it('is found among the settings of a closed part', () => {
    const part = [setting(FULL, 'llm.top_p')];
    expect(refusedAmong(part, FULL, {})).toBe(false);
    expect(refusedAmong(part, FULL, {'llm.temperature': 'no'})).toBe(false);
    expect(refusedAmong(part, FULL, {'llm.top_p': 'no'})).toBe(true);
    expect(refusedAmong(part, withValue(FULL, 'llm.top_p', 4), {})).toBe(true);
  });
});

describe('the fields that can show a refusal', () => {
  it('are the drawn ones: not what the model does not take', () => {
    const paths = drawnPaths(CHOICES, FULL);
    expect(['stt.model', 'tts.voice', 'tts.settings.speed', 'llm.top_p', 'barge_in.min_words'].every((path) => paths.has(path))).toBe(true);
    expect(modelOf(CHOICES, 'tts', FULL)!.not_taken).toContain('clone_strength');
    expect(paths.has('tts.settings.clone_strength')).toBe(false);
    expect(paths.has('llm')).toBe(false);
  });
});

describe('the room for a talk', () => {
  const {chars_per_token, reserved_tokens} = CHOICES.room;
  const window = modelOf(CHOICES, 'llm', FULL)!.context_window!;
  /** The longest text that fits beside an answer of so many tokens. */
  const fits = (answer: number) => 'x'.repeat((window - reserved_tokens - answer) * chars_per_token);

  it('counts the texts, SRW\'s rules and the longest answer against the window', () => {
    expect(noRoom(CHOICES, FULL, fits(300))).toBeNull();
    expect(noRoom(CHOICES, FULL, `${fits(300)}x`)).toEqual({needed: window + 1, window, model: modelOf(CHOICES, 'llm', FULL)!.label});
    const long = withValue(FULL, 'llm.max_output_tokens', 1000);
    expect(noRoom(CHOICES, long, fits(300))).toMatchObject({needed: window + 700});
    expect(noRoom(CHOICES, long, fits(1000))).toBeNull();
  });

  it('says nothing where the window is not known', () => {
    expect(noRoom(CHOICES, {...FULL, llm: {model: QWEN}}, 'x'.repeat(900_000))).toBeNull();
    expect(noRoom(CHOICES, {}, 'x'.repeat(900_000))).toBeNull();
  });
});

describe('the rest', () => {
  it('knows whether a gateway can speak with three models of one\'s own', () => {
    const having = (...own: (boolean | null)[]) =>
      ownVoices({...CHOICES, gateways: own.map((own_voices) => ({label: null, models: [], own_voices}))});
    expect([having(false, true), having(false, null), having(false), having()]).toEqual(['yes', 'unknown', 'no', 'none']);
  });

  it('knows the voices of a server only where the model tells them', () => {
    const model = (id: string) => CHOICES.stages.tts.models.find((each) => each.model === id) as VoiceModel;
    expect(knownVoices(model('kokoro-82m'))).toContain('af_heart');
    expect(knownVoices(model('house-voices'))).toEqual([]);
    expect(knownVoices(model('eleven_v4_turbo'))).toEqual([]);
  });

  it('reads one entry per line', () => {
    expect(linesOf(' Beispielhof \n\n  Main Street')).toEqual(['Beispielhof', 'Main Street']);
  });
});
