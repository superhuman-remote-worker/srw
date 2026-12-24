/**
 * The three models of a voice pipeline as a form: which settings there are
 * comes from the schemas of `GET /api/live/voice-models`, and what a person
 * sets is kept in the stored form (`engine`), blank ones left out.
 */
import type {JsonSchema} from '../../core/models/connector-driver.model';
import {ttsBackendForModelId, voicesForModelId} from '../../core/models/tts-voices';
import {
  OwnVoiceEngine, VOICE_STAGES, VoiceChoices, VoiceModel, VoiceStage, VoiceStageEngine,
} from '../../core/models/voice.model';
import {FormNode, ProblemReason, initialState, parseSchema, problemsOf} from '../datasources/connector-forms/schema-form';

export const ELEVENLABS = 'elevenlabs';

/** A pipeline while somebody puts it together. */
export type VoiceDraft = Partial<Record<VoiceStage, VoiceStageEngine>> & Record<string, unknown>;

/** One setting of a stage or of the talk. */
export interface VoiceSetting {
  /** Where it stands in `engine`, e.g. `tts.settings.speed`. */
  path: string;
  name: string;
  /** Its texts: `voicePipelines.setting.<texts>.label`. */
  texts: string;
  node: FormNode;
  /** One few people need (`x-srw-group`). */
  advanced: boolean;
}

/** What refuses a field, by its path: `name`, `prompt`, else its place in `engine` (`tts.settings.speed`). */
export type VoiceErrors = Partial<Record<string, string>>;

export interface VoiceProblem {
  reason: ProblemReason;
  min?: number;
  max?: number;
  /** The entry of a list it is about, counted from 1. */
  line?: number;
}

/** What the form draws by itself, with lists of what there is. */
const DRAWN_APART = new Set(['model', 'voice', 'voice_label']);

/** The settings of a stage or of the talk, the parts inside it included, and those few people need last. */
export function settingsOf(schema: JsonSchema | undefined, part: VoiceStage | 'talk'): VoiceSetting[] {
  if (!schema) return [];
  const found: VoiceSetting[] = [];
  const walk = (node: FormNode, at: string): void => {
    for (const group of node.groups) {
      for (const field of group.fields) {
        const path = at ? `${at}.${field.key}` : field.key;
        if (field.kind === 'object') walk(field, path);
        else if (part === 'talk' || !DRAWN_APART.has(field.key)) {
          found.push({path, name: field.key, texts: `${part}.${field.key}`, node: field, advanced: group.name !== null});
        }
      }
    }
  };
  walk(parseSchema(schema), part === 'talk' ? '' : part);
  return found.sort((a, b) => Number(a.advanced) - Number(b.advanced));
}

export function valueAt(engine: object, path: string): unknown {
  return path.split('.').reduce<unknown>(
    (value, key) => (value !== null && typeof value === 'object' ? (value as Record<string, unknown>)[key] : undefined), engine,
  );
}

/** A copy with one setting changed. `undefined` takes it out, and with it a part that is empty then. */
export function withValue<T extends object>(engine: T, path: string, value: unknown): T {
  const [key, ...rest] = path.split('.');
  const copy = {...engine} as Record<string, unknown>;
  if (rest.length) {
    const inner = copy[key];
    const part = withValue(inner !== null && typeof inner === 'object' ? inner : {}, rest.join('.'), value);
    value = Object.keys(part).length ? part : undefined;
  }
  if (value === undefined) delete copy[key];
  else copy[key] = value;
  return copy as T;
}

export function modelOf(choices: VoiceChoices | null, stage: VoiceStage, engine: VoiceDraft): VoiceModel | null {
  const id = engine[stage]?.model;
  return (id && choices?.stages[stage].models.find(({model}) => model === id)) || null;
}

/** The settings of the chosen model's format. None without a model, or where its format is not known. */
export function stageSettings(choices: VoiceChoices | null, stage: VoiceStage, engine: VoiceDraft): VoiceSetting[] {
  const format = modelOf(choices, stage, engine)?.format;
  return settingsOf(format ? choices!.stages[stage].formats[format] : undefined, stage);
}

export function talkSettings(choices: VoiceChoices | null): VoiceSetting[] {
  return settingsOf(choices?.engine, 'talk');
}

/** What counts where the voice sets nothing: the model's, else SRW's own. `undefined`: nothing is sent. */
export function countsUnset(choices: VoiceChoices, engine: VoiceDraft, setting: VoiceSetting): unknown {
  const [part] = setting.path.split('.');
  const stage = VOICE_STAGES.find((each) => each === part);
  if (stage) return modelOf(choices, stage, engine)?.defaults[setting.name] ?? setting.node.defaultValue;
  const language = String(engine['language'] ?? choices.engine.properties?.['language']?.default ?? '');
  return setting.node.defaultValue ?? choices.sentences[language]?.[setting.name];
}

/** How many settings a stage has besides its model; a voice and its label are one. */
export function settingsSet(stage: VoiceStageEngine | undefined): number {
  const {model: _model, voice, voice_label, settings, ...rest} = stage ?? {model: ''};
  return Object.keys(rest).length + Object.keys(settings ?? {}).length + (voice || voice_label ? 1 : 0);
}

/**
 * Another model for a stage. Settings belong to the model they were chosen for
 * and go with it. A voice stays where the new model has it too: those of an
 * ElevenLabs account are the same for all its models.
 */
export function withModel(choices: VoiceChoices, engine: VoiceDraft, stage: VoiceStage, model: string): VoiceDraft {
  const before = engine[stage];
  if (before?.model === model) return engine;
  const next: VoiceStageEngine = {model};
  if (stage === 'tts' && before?.voice) {
    const [from, to] = [modelOf(choices, stage, engine), choices.stages.tts.models.find((each) => each.model === model)];
    const account = from?.format === ELEVENLABS && to?.format === ELEVENLABS;
    if (account || voicesForModelId(model).includes(before.voice)) {
      next.voice = before.voice;
      if (before.voice_label) next.voice_label = before.voice_label;
    }
  }
  return {...engine, [stage]: next};
}

/** Whether somebody could speak with three models of their choice: `none` without any gateway, `unknown` if none answers. */
export function ownVoices({gateways}: VoiceChoices): 'yes' | 'no' | 'unknown' | 'none' {
  if (!gateways.length) return 'none';
  if (gateways.some(({own_voices}) => own_voices)) return 'yes';
  return gateways.some(({own_voices}) => own_voices === null) ? 'unknown' : 'no';
}

/** A list of text, one entry per line. */
export function linesOf(text: string): string[] {
  return text.split('\n').map((line) => line.trim()).filter(Boolean);
}

/** The first thing wrong with a value a person typed. */
export function problemOf(node: FormNode, value: unknown): VoiceProblem | null {
  if (value === undefined) return null;
  const [found] = problemsOf(node, initialState(node, value), '', false, false);
  if (!found) return null;
  const line = node.kind === 'list' && found.pointer ? Number(found.pointer.slice(1)) + 1 : undefined;
  const at = line ? node.item! : node;
  const max = found.reason === 'too_long' ? at.maxLength : found.reason === 'too_many' ? at.maxItems : at.maximum;
  return {
    reason: found.reason,
    ...(at.minimum !== null && {min: at.minimum}),
    ...(max !== null && {max}),
    ...(line && {line}),
  };
}

/** The fields the form draws, by their paths: what a model does not take is not among them. */
export function drawnPaths(choices: VoiceChoices, engine: VoiceDraft): Set<string> {
  const paths = [...talkSettings(choices).map(({path}) => path), 'tts.voice', 'tts.voice_label'];
  for (const stage of VOICE_STAGES) {
    const hidden = modelOf(choices, stage, engine)?.not_taken ?? [];
    paths.push(`${stage}.model`, ...stageSettings(choices, stage, engine).filter(({name}) => !hidden.includes(name)).map(({path}) => path));
  }
  return new Set(paths);
}

/** What a save cannot be asked for yet, by the path of its field. */
export function draftProblems(choices: VoiceChoices, engine: VoiceDraft): Record<string, VoiceProblem> {
  const problems: Record<string, VoiceProblem> = {};
  for (const stage of VOICE_STAGES) {
    if (!engine[stage]?.model) problems[`${stage}.model`] = {reason: 'required'};
    const model = modelOf(choices, stage, engine);
    if (stage === 'tts' && model?.format === ELEVENLABS && !engine.tts!.voice && !model.defaults['voice']) {
      problems['tts.voice'] = {reason: 'required'};
    }
  }
  const settings = [...VOICE_STAGES.flatMap((stage) => stageSettings(choices, stage, engine)), ...talkSettings(choices)];
  for (const {path, node} of settings) {
    const problem = problemOf(node, valueAt(engine, path));
    if (problem) problems[path] = problem;
  }
  return problems;
}

/** Whether one of these settings is wrong or was refused. */
export function refusedAmong(settings: readonly VoiceSetting[], engine: VoiceDraft, errors: VoiceErrors): boolean {
  return settings.some(({path, node}) => !!errors[path] || !!problemOf(node, valueAt(engine, path)));
}

/** The tokens the texts of a voice need beside a talk, where the talking model reads fewer at once. */
export function noRoom(choices: VoiceChoices, engine: VoiceDraft, prompt: string): {needed: number; window: number; model: string} | null {
  const model = modelOf(choices, 'llm', engine);
  if (!model?.context_window) return null;
  const {chars_per_token, reserved_tokens} = choices.room;
  const answer = Number(engine.llm!['max_output_tokens'] ?? model.defaults['max_output_tokens'] ?? 0);
  const needed = Math.ceil(prompt.trim().length / chars_per_token) + reserved_tokens + answer;
  return needed > model.context_window ? {needed, window: model.context_window, model: model.label} : null;
}

/** A form's own copy of an installed voice. */
export function copyInstalled(engine: OwnVoiceEngine): VoiceDraft {
  return structuredClone(engine);
}

/** The voices a server of OpenAI's format is known to have; ElevenLabs' are read from the account. */
export function knownVoices(model: VoiceModel): readonly string[] {
  return model.format !== ELEVENLABS && ttsBackendForModelId(model.model) !== ELEVENLABS ? voicesForModelId(model.model) : [];
}
