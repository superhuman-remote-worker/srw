import {ACCOUNT_ME, ResourceScope} from '../../core/models/workspace-template.model';
import {VoiceDocument, VoiceEngine, isGptLive} from '../../core/models/voice.model';
import type {HelperModel} from '../../core/services/model.service';
import {DESCRIPTION, DISPLAY_NAME, displayName, templateDescription} from '../workspaces/workspace-template-utils';

/** What a person chooses first: a chain on servers of their choice, or one model of OpenAI. */
export type VoiceKind = 'pipeline' | 'gpt-live';
export const VOICE_KINDS: readonly VoiceKind[] = ['pipeline', 'gpt-live'];

export type VoiceField = 'name' | 'prompt' | 'model' | 'voice' | 'voice_label' | 'speech_eagerness';

export interface VoiceFormValue {
  displayName: string;
  description: string;
  scope: ResourceScope;
  /** How the voice speaks. */
  prompt: string;
  /** Null only for a new voice, until somebody has chosen. */
  kind: VoiceKind | null;
  /** The settings of each kind. The one not shown keeps its values, and only the chosen one is stored. */
  engines: Record<VoiceKind, Partial<VoiceEngine>>;
}

export function emptyVoice(scope: ResourceScope): VoiceFormValue {
  return {displayName: '', description: '', scope: {...scope}, prompt: '', kind: null, engines: {pipeline: {}, 'gpt-live': {}}};
}

export function fromVoice(doc: VoiceDocument): VoiceFormValue {
  const {engine, prompt} = doc.spec.runtime.config.config.live;
  const kind: VoiceKind = isGptLive(engine.model) ? 'gpt-live' : 'pipeline';
  const empty = emptyVoice(doc.metadata.scope);
  return {
    ...empty,
    displayName: displayName(doc),
    description: templateDescription(doc),
    prompt: prompt ?? '',
    kind,
    engines: {...empty.engines, [kind]: {...engine}},
  };
}

/** The live voice models of one kind among those a person may use. */
export function voicesOf(kind: VoiceKind, models: readonly HelperModel[]): HelperModel[] {
  return models.filter((model) => isGptLive(model.id) === (kind === 'gpt-live'));
}

/** The other kind, with the values it had; a kind with one model needs no choice of it. */
export function withKind(
  {engines}: VoiceFormValue, kind: VoiceKind, models: readonly HelperModel[],
): Pick<VoiceFormValue, 'kind' | 'engines'> {
  const offered = voicesOf(kind, models);
  if (engines[kind].model || offered.length !== 1) return {kind, engines};
  return {kind, engines: {...engines, [kind]: {...engines[kind], model: offered[0].id}}};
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
  const prompt = value.prompt.trim();
  const {test} = doc.spec.runtime.config.config.live;
  doc.spec.runtime.config.config.live = {
    ...(prompt ? {prompt} : {}),
    engine: withoutBlanks(value.kind ? value.engines[value.kind] : {}),
    // The form does not show it yet.
    ...(test ? {test} : {}),
  };
  return doc;
}

/** The server refuses an empty name: what is not set is left out. */
function withoutBlanks(engine: Partial<VoiceEngine>): VoiceEngine {
  const kept = Object.entries(engine)
    .map(([key, value]) => [key, typeof value === 'string' ? value.trim() : value])
    .filter(([, value]) => value !== '' && value != null);
  return {model: '', ...Object.fromEntries(kept)};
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

/** A server's refusal names the field first (`live.engine.model: …`). Null when it is about none of the form's. */
export function fieldRefusal(detail: string): {field: VoiceField; message: string} | null {
  const [, path, message] = /^live\.(?:engine\.)?(\w+): ([\s\S]+)$/.exec(detail) ?? [];
  const field = (['prompt', 'model', 'voice', 'voice_label', 'speech_eagerness'] as const).find((name) => name === path);
  return field ? {field, message} : null;
}
