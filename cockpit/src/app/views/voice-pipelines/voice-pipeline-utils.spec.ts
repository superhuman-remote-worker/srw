import {describe, expect, it} from 'vitest';
import {readFileSync} from 'node:fs';
import {MAX_VOICE_TEXT, OwnVoiceEngine, VoiceChoices, VoiceDocument, isGptLive} from '../../core/models/voice.model';
import {
  VoiceFormValue, copyOf, emptyVoice, fieldRefusal, fromVoice, pipelineKind, resourceName, standingErrors, toVoice, voicesOf, withKind,
} from './voice-pipeline-utils';

const STORED: VoiceDocument = {
  apiVersion: 'srw/v1alpha1', kind: 'Expert',
  metadata: {
    name: 'front-desk', scope: {kind: 'Project', name: 'p-1'}, tags: ['evening'],
    annotations: {'srw.io/display-name': 'Front desk', 'srw.io/description': 'Evenings', 'srw.io/color': '#112233'},
  },
  spec: {
    runtime: {
      adapter: 'srw/v1',
      config: {config: {driver: 'live', live: {
        prompt: 'Speak warmly.',
        engine: {model: 'gpt-live-1.1', voice: 'marin', voice_label: 'Marin, calm', speech_eagerness: 'low'},
      }}},
    },
  },
};
const engine = (doc: VoiceDocument) => doc.spec.runtime.config.config.live.engine;

describe('a voice as a form', () => {
  it('reads a stored voice and writes the same document back', () => {
    expect(toVoice(fromVoice(STORED), STORED)).toEqual(STORED);
  });

  it('changes only what the form holds and keeps the rest of the document', () => {
    const doc = toVoice({...fromVoice(STORED), displayName: ' Night desk ', prompt: '  '}, STORED);
    expect(doc.metadata).toEqual({...STORED.metadata, annotations: {...STORED.metadata.annotations, 'srw.io/display-name': 'Night desk'}});
    expect(doc.spec.runtime.config.config.live).toEqual({engine: engine(STORED)});
    expect(STORED.metadata.annotations!['srw.io/display-name']).toBe('Front desk');
  });

  it('writes a new voice as a live expert named after what a person typed', () => {
    const value: VoiceFormValue = {...emptyVoice({kind: 'Account', name: 'me'}), displayName: 'Straße & Café, abends', kind: 'gpt-live'};
    value.engines['gpt-live'] = {model: 'gpt-live-1.1', voice: ' ', voice_label: '', speech_eagerness: undefined};
    expect(toVoice(value)).toEqual({
      apiVersion: 'srw/v1alpha1', kind: 'Expert',
      metadata: {name: 'strasse-cafe-abends', scope: {kind: 'Account', name: 'me'}, annotations: {'srw.io/display-name': 'Straße & Café, abends'}},
      spec: {runtime: {adapter: 'srw/v1', config: {config: {driver: 'live', live: {engine: {model: 'gpt-live-1.1'}}}}}},
    });
  });

  it('keeps the values of the other kind, and stores only the chosen one', () => {
    const value = fromVoice(STORED);
    expect(value.kind).toBe('gpt-live');
    const switched: VoiceFormValue = {...value, kind: 'installed', engines: {...value.engines, installed: {model: 'cascade-gpu'}}};
    expect(engine(toVoice(switched, STORED))).toEqual({model: 'cascade-gpu'});
    expect(engine(toVoice({...switched, kind: 'gpt-live'}, STORED))).toEqual(engine(STORED));
  });

  it('keeps what a voice of the gateway carries although the form does not show it', () => {
    const doc = structuredClone(STORED);
    doc.spec.runtime.config.config.live.engine = {model: 'cascade-gpu', voice: 'thorsten'};
    const value = fromVoice(doc);
    expect(value.kind).toBe('installed');
    expect(toVoice(value, doc)).toEqual(doc);
  });

  it('reads three models and writes them back, an empty sentence and what the form does not know included', () => {
    const doc = structuredClone(STORED);
    const own: OwnVoiceEngine = {
      language: 'en', filler: '', turn: {smart_turn: false}, later: {x: 1},
      stt: {model: 'scribe_v3'}, llm: {model: 'gemma-4-12b-it', temperature: 0}, tts: {model: 'kokoro-82m', voice: 'af_heart', settings: {speed: 0.93}},
    };
    doc.spec.runtime.config.config.live.engine = own;
    const value = fromVoice(doc);
    expect(value.kind).toBe('stages');
    expect(toVoice(value, doc)).toEqual(doc);
    value.engines.stages.tts = {...own.tts, voice: ' af_heart ', voice_label: ' '};
    expect(engine(toVoice(value, doc))).toEqual(own);
  });

  it('keeps what the voice is tried out with, in a copy too', () => {
    const doc = structuredClone(STORED);
    const test = {situations: [{say: 'Is the pool 8V open?', handover: 'must'}]};
    doc.spec.runtime.config.config.live.test = test;
    const {live} = toVoice({...fromVoice(doc), prompt: 'Faster.'}, doc).spec.runtime.config.config;
    expect(live).toEqual({engine: engine(STORED), prompt: 'Faster.', test});
    expect(toVoice(copyOf(doc, 'Night desk')).spec.runtime.config.config.live.test).toEqual(test);
    // Taken out in the form, it is gone from the stored voice.
    expect(toVoice({...fromVoice(doc), test: undefined}, doc).spec.runtime.config.config.live).not.toHaveProperty('test');
  });

  it('copies a voice into the own ones under a new name', () => {
    const copy = copyOf(STORED, 'Front desk (copy)');
    expect(copy).toMatchObject({displayName: 'Front desk (copy)', prompt: 'Speak warmly.', scope: {kind: 'Account', name: 'me'}});
    expect(toVoice(copy).metadata.name).toBe('front-desk-copy');
  });
});

describe('the kinds', () => {
  const row = (id: string) => ({id, label: id.toUpperCase(), configured: true});
  const both = [row('cascade-gpu'), row('gpt-live-1.1'), row('cascade-cpu')];

  it('tell GPT-Live from the voices of the gateway', () => {
    expect(voicesOf('gpt-live', both).map((m) => m.id)).toEqual(['gpt-live-1.1']);
    expect(voicesOf('pipeline', both).map((m) => m.id)).toEqual(['cascade-gpu', 'cascade-cpu']);
  });

  it('take the only model there is, and leave a choice among several open', () => {
    const value = emptyVoice({kind: 'Account', name: 'me'});
    expect(withKind(value, 'gpt-live', both)).toEqual({kind: 'gpt-live', engines: {...value.engines, 'gpt-live': {model: 'gpt-live-1.1'}}});
    expect(withKind(value, 'installed', both)).toEqual({kind: 'installed', engines: value.engines});
    expect(withKind(value, 'installed', both.slice(1)).engines.installed).toEqual({model: 'cascade-cpu'});
  });

  it("let a new pipeline speak the person's language, and change none that is there", () => {
    const value = emptyVoice({kind: 'Account', name: 'me'});
    expect(withKind(value, 'stages', both, 'en').engines.stages).toEqual({language: 'en'});
    const begun = {...value, engines: {...value.engines, stages: {stt: {model: 'scribe_v3'}}}};
    expect(withKind(begun, 'stages', both, 'en').engines.stages).toEqual({stt: {model: 'scribe_v3'}});
  });

  it('show the pipeline a person had, else one of their own unless no gateway can speak with it', () => {
    const value = emptyVoice({kind: 'Account', name: 'me'});
    const able = (own_voices: boolean | null) => ({gateways: [{label: null, models: [], own_voices}]}) as unknown as VoiceChoices;
    expect([able(true), able(false), able(null), null].map((choices) => pipelineKind(value, choices))).toEqual(['stages', 'installed', 'installed', 'stages']);
    expect(pipelineKind({...value, engines: {...value.engines, installed: {model: 'cascade-gpu'}}}, able(true))).toBe('installed');
    expect(pipelineKind({...value, engines: {...value.engines, stages: {tts: {model: 'kokoro-82m'}}}}, able(false))).toBe('stages');
  });

  it('keep what stood there before', () => {
    const value = fromVoice(STORED);
    expect(withKind({...value, engines: {...value.engines, 'gpt-live': {model: 'gpt-live-1'}}}, 'gpt-live', both).engines['gpt-live'])
      .toEqual({model: 'gpt-live-1'});
  });
});

describe('resourceName', () => {
  it.each([
    ['Grüße, Zürich!', 'grusse-zurich'],
    ['  --Front   desk-- ', 'front-desk'],
    ['7 to 9', '7-to-9'],
    [`${'a'.repeat(62)} b`, 'a'.repeat(62)],
  ])('makes of %j a name the server takes', (typed, name) => {
    expect(resourceName(typed)).toBe(name);
  });

  it('finds a name for letters it cannot write, each time another', () => {
    const [one, two] = [resourceName('日本語'), resourceName('日本語')];
    expect(one).toMatch(/^voice-[0-9a-f]{8}$/);
    expect(two).not.toBe(one);
  });
});

describe('fieldRefusal', () => {
  it.each([
    ['live.prompt: 12 characters too long. All texts share 48000.', {path: 'prompt', message: '12 characters too long. All texts share 48000.'}],
    ['live.engine.model: name the live voice model the voice speaks with', {path: 'model', message: 'name the live voice model the voice speaks with'}],
    ['live.engine.voice: expected a name', {path: 'voice', message: 'expected a name'}],
    ['live.engine.voice_label: expected a name', {path: 'voice_label', message: 'expected a name'}],
    ['live.engine.speech_eagerness: one of low, medium, high', {path: 'speech_eagerness', message: 'one of low, medium, high'}],
    ['live.engine.tts.settings.speed: must be a number from 0.7 to 1.2', {path: 'tts.settings.speed', message: 'must be a number from 0.7 to 1.2'}],
    ['live.engine.hold_phrases[2]: at most 80 characters', {path: 'hold_phrases', message: 'at most 80 characters', line: 3}],
    ['subagents.roster.desk.live.engine.model: is missing', null],
    ['Something else: went wrong', null],
  ])('puts %j where it belongs', (detail, expected) => {
    expect(fieldRefusal(detail)).toEqual(expected);
  });
});

describe('standingErrors', () => {
  const value = emptyVoice({kind: 'Account', name: 'me'});
  const before: VoiceFormValue = {...value, displayName: 'Desk', kind: 'stages', engines: {
    ...value.engines, stages: {llm: {model: 'gemma-4-12b-it', temperature: 3}, tts: {model: 'kokoro-82m', settings: {speed: 9}}}}};
  const errors = {name: 'taken', prompt: 'too long', 'llm.temperature': 'too high', 'tts.settings.speed': 'too fast'};
  const after = (change: Partial<VoiceFormValue>) => Object.keys(standingErrors(errors, before, {...before, ...change}));
  const stages = (change: object) => ({engines: {...before.engines, stages: {...before.engines.stages, ...change}}});

  it('keeps the refusals of what is as it was', () => {
    expect(after({description: 'x'})).toEqual(Object.keys(errors));
    expect(after({displayName: 'Desk 2'})).not.toContain('name');
    expect(after({scope: {kind: 'Project', name: 'p-1'}})).toEqual(['prompt', 'llm.temperature', 'tts.settings.speed']);
    expect(after({prompt: 'x'})).not.toContain('prompt');
    expect(after(stages({tts: {model: 'kokoro-82m', settings: {speed: 1}}}))).toEqual(['name', 'prompt', 'llm.temperature']);
  });

  it('drops the one of a setting with its model, and those of another kind', () => {
    expect(after(stages({llm: {model: 'qwen-3.8-27b', temperature: 3}}))).toEqual(['name', 'prompt', 'tts.settings.speed']);
    expect(after({kind: 'gpt-live'})).toEqual(['name', 'prompt']);
  });
});

describe('what the server says too', () => {
  const server = (file: string) => readFileSync(`../src/${file}`, 'utf8');

  it('counts to the same number', () => {
    const [, tokens, each] = /^MAX_INSTRUCTION_CHARS = ([\d_]+) \* (\d+)$/m.exec(
      server('orchestrator/services/live/instructions.py'),
    )!;
    expect(MAX_VOICE_TEXT).toBe(Number(tokens.replace(/_/g, '')) * Number(each));
  });

  it('knows GPT-Live by the same beginning of a name', () => {
    const [, prefix] = /^GPT_LIVE_MODEL_PREFIX = "([^"]+)"$/m.exec(server('shared/runtime/live/say_now.py'))!;
    expect(isGptLive(` ${prefix.toUpperCase()}-9`)).toBe(true);
    expect(isGptLive(`my-${prefix}`)).toBe(false);
    expect(isGptLive(null)).toBe(false);
  });
});
