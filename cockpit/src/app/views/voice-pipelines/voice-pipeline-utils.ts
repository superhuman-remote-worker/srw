import {ACCOUNT_ME, ResourceScope} from '../../core/models/workspace-template.model';
import {
  OwnVoiceEngine, VoiceChoices, VoiceDocument, VoiceEngine, VoiceLive, VOICE_STAGES, hasStages, isGptLive,
} from '../../core/models/voice.model';
import type {HelperModel} from '../../core/services/model.service';
import {DESCRIPTION, DISPLAY_NAME, displayName, templateDescription} from '../workspaces/workspace-template-utils';
import {VoiceDraft, VoiceErrors, ownVoices, valueAt} from './voice-stages';

/** What a person chooses first: a chain on servers of their choice, or one model of OpenAI. */
export type VoiceBase = 'pipeline' | 'gpt-live';
export const VOICE_BASES: readonly VoiceBase[] = ['pipeline', 'gpt-live'];

/** What an engine is: a pipeline of three models, one installed in the voice gateway, or GPT-Live. */
export type VoiceKind = 'stages' | 'installed' | 'gpt-live';
export const PIPELINE_KINDS = ['stages', 'installed'] as const satisfies readonly VoiceKind[];

export function baseOf(kind: VoiceKind): VoiceBase {
  return kind === 'gpt-live' ? kind : 'pipeline';
}

export interface VoiceEngines {
  stages: VoiceDraft;
  installed: Partial<VoiceEngine>;
  'gpt-live': Partial<VoiceEngine>;
}

export interface VoiceFormValue {
  displayName: string;
  description: string;
  scope: ResourceScope;
  /** How the voice speaks. */
  prompt: string;
  /** Null only for a new voice, until somebody has chosen. */
  kind: VoiceKind | null;
  /** The settings of each kind. The one not shown keeps its values, and only the chosen one is stored. */
  engines: VoiceEngines;
  /** What the voice is tried out with (`shared/live_voice/tryout.py`). */
  test?: Record<string, unknown>;
}

export function emptyVoice(scope: ResourceScope): VoiceFormValue {
  return {displayName: '', description: '', scope: {...scope}, prompt: '', kind: null, engines: {stages: {}, installed: {}, 'gpt-live': {}}};
}

export function fromVoice(doc: VoiceDocument): VoiceFormValue {
  const {engine, prompt, test} = doc.spec.runtime.config.config.live;
  const kind: VoiceKind = hasStages(engine) ? 'stages' : isGptLive(engine.model) ? 'gpt-live' : 'installed';
  const empty = emptyVoice(doc.metadata.scope);
  return {
    ...empty,
    displayName: displayName(doc),
    description: templateDescription(doc),
    prompt: prompt ?? '',
    kind,
    engines: {...empty.engines, [kind]: structuredClone(engine)},
    ...(test && {test: structuredClone(test)}),
  };
}

/** The project whose grants count for a voice, as the lists of models take it. */
export function projectsOf({kind, name}: ResourceScope): string[] {
  return kind === 'Project' ? [name] : [];
}

/** The live voice models on one base among those a person may use. */
export function voicesOf(base: VoiceBase, models: readonly HelperModel[]): HelperModel[] {
  return models.filter((model) => isGptLive(model.id) === (base === 'gpt-live'));
}

/** Another kind, with the values it had; a kind with one model needs no choice of it, and a
 *  new pipeline speaks the person's language. */
export function withKind(
  {engines}: VoiceFormValue, kind: VoiceKind, models: readonly HelperModel[], language?: string,
): Pick<VoiceFormValue, 'kind' | 'engines'> {
  if (kind === 'stages') {
    const fresh = !Object.keys(engines.stages).length && !!language;
    return {kind, engines: fresh ? {...engines, stages: {language}} : engines};
  }
  const offered = voicesOf(baseOf(kind), models);
  if (engines[kind].model || offered.length !== 1) return {kind, engines};
  return {kind, engines: {...engines, [kind]: {...engines[kind], model: offered[0].id}}};
}

/** Which pipeline a person sees first: the one they had, else one of their own, unless no gateway can speak with it. */
export function pipelineKind({engines}: VoiceFormValue, choices: VoiceChoices | null): VoiceKind {
  if (VOICE_STAGES.some((stage) => engines.stages[stage])) return 'stages';
  if (engines.installed.model) return 'installed';
  return choices && ownVoices(choices) !== 'yes' ? 'installed' : 'stages';
}

/** The document to store: a new one, or `stored` with what the form holds. */
export function toVoice(value: VoiceFormValue, stored?: VoiceDocument): VoiceDocument {
  const doc: VoiceDocument = stored ? structuredClone(stored) : {
    apiVersion: 'srw/v1alpha1',
    kind: 'Expert',
    metadata: {name: resourceName(value.displayName), scope: {...value.scope}},
    spec: {runtime: {adapter: 'srw/v1', config: {config: {driver: 'live', live: {engine: {model: ''}}}}}},
  };
  const annotations: Record<string, string> = {...doc.metadata.annotations, [DISPLAY_NAME]: value.displayName.trim()};
  const description = value.description.trim();
  if (description) annotations[DESCRIPTION] = description;
  else delete annotations[DESCRIPTION];
  doc.metadata.annotations = annotations;
  doc.spec.runtime.config.config.live = liveOf(value);
  return doc;
}

/** The block of the voice as the form has it: what a save stores and a test speaks with. */
export function liveOf(value: VoiceFormValue): VoiceLive {
  const prompt = value.prompt.trim();
  return {...(prompt && {prompt}), engine: storedEngine(value), ...(value.test && {test: value.test})};
}

/** The server refuses an empty name: what is not set is left out. */
function withoutBlanks<T extends object>(engine: T): T {
  const kept = Object.entries(engine)
    .map(([key, value]) => [key, typeof value === 'string' ? value.trim() : value])
    .filter(([, value]) => value !== '' && value != null);
  return Object.fromEntries(kept) as T;
}

function storedEngine({kind, engines}: VoiceFormValue): VoiceEngine | OwnVoiceEngine {
  if (kind !== 'stages') return {model: '', ...(kind && withoutBlanks(engines[kind]))};
  // An empty sentence says "nothing" and stays; the names of a stage are typed like those of the other kinds.
  const {stages} = engines;
  const names = VOICE_STAGES.filter((stage) => stages[stage]).map((stage) => [stage, withoutBlanks(stages[stage]!)]);
  return {...stages, ...Object.fromEntries(names)} as OwnVoiceEngine;
}

export function copyOf(doc: VoiceDocument, name: string): VoiceFormValue {
  return {...fromVoice(doc), displayName: name, scope: {...ACCOUNT_ME}};
}

/** The stored name of a new voice, from the one a person typed. Manifests refer to it. */
export function resourceName(typed: string): string {
  const name = typed.toLowerCase().replace(/ß/g, 'ss').normalize('NFKD').replace(/[\u0300-\u036f]/g, '')
    .replace(/[^a-z0-9]+/g, '-').replace(/^-+/, '').slice(0, 63).replace(/-+$/, '');
  return name || `voice-${crypto.randomUUID().slice(0, 8)}`;
}

/** A server's refusal names the field first (`live.engine.tts.settings.speed: …`). Null when it names none. */
export function fieldRefusal(detail: string): {path: string; message: string; line?: number} | null {
  const [, path, entry, message] = /^live\.(?:engine\.)?([\w.]+)(?:\[(\d+)\])?: ([\s\S]+)$/.exec(detail) ?? [];
  return path ? {path, message, ...(entry && {line: Number(entry) + 1})} : null;
}

/** The refusals that still hold after a change: those of fields that are as they were. */
export function standingErrors(errors: VoiceErrors, before: VoiceFormValue, after: VoiceFormValue): VoiceErrors {
  const at = (value: VoiceFormValue, path: string): unknown => {
    if (path === 'name') return [value.displayName, value.scope];
    if (path === 'prompt') return value.prompt;
    const engine = value.kind ? value.engines[value.kind] : {};
    // A setting is refused for its model too.
    return [value.kind, valueAt(engine, path), valueAt(engine, `${path.split('.')[0]}.model`)];
  };
  return Object.fromEntries(Object.entries(errors).filter(([path]) => JSON.stringify(at(before, path)) === JSON.stringify(at(after, path))));
}
