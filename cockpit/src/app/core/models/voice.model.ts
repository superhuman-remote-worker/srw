/** Stored voices (experts with `driver: live`), as `/api/experts?driver=live`
 *  lists them and `/api/manifests/apply` stores them.
 *  Fields: `src/shared/runtime/live/live_block.py`. */
import type {JsonSchema} from './connector-driver.model';
import type {LiveTalkTransport} from '../audio/live-talk-client';
import {ResourceDocument, ResourceItem, ResourceScope} from './workspace-template.model';

export type SpeechEagerness = 'low' | 'medium' | 'high';

/** What a voice is made of: one model that hears and speaks. The other form is
 *  {@link OwnVoiceEngine}. */
export interface VoiceEngine {
  model: string;
  voice?: string;
  /** What a person reads instead of `voice`. */
  voice_label?: string;
  speech_eagerness?: SpeechEagerness;
}

/** Recognition, talking model and speech: the three models of a voice pipeline. */
export type VoiceStage = 'stt' | 'llm' | 'tts';
export const VOICE_STAGES: readonly VoiceStage[] = ['stt', 'llm', 'tts'];

/** One model of a pipeline and how this voice uses it. The talking model's
 *  settings stand beside `model`, those of the others in `settings`. */
export interface VoiceStageEngine {
  model: string;
  voice?: string;
  voice_label?: string;
  settings?: Record<string, unknown>;
  [setting: string]: unknown;
}

/** What a voice is made of: three models of the catalog, and the settings of
 *  the talk (`language`, `turn`, `barge_in`, sentences). */
export type OwnVoiceEngine = Record<VoiceStage, VoiceStageEngine> & Record<string, unknown>;

/** `GET /api/live/voice-models`: what a pipeline can be made of. */
export interface VoiceChoices {
  /** The settings of the talk, without the stages. */
  engine: JsonSchema;
  stages: Record<VoiceStage, VoiceStageChoices>;
  gateways: VoiceGateway[];
  /** For the warning about a talking model whose window is too small. */
  room: {chars_per_token: number; reserved_tokens: number};
  /** Per language, what is said (and what does not interrupt) when a voice sets nothing. */
  sentences: Record<string, Record<string, unknown>>;
}

export interface VoiceStageChoices {
  /** Per format the settings of the stage, as a schema of `engine.<stage>`. */
  formats: Record<string, JsonSchema>;
  models: VoiceModel[];
}

export interface VoiceModel {
  model: string;
  label: string;
  format: string | null;
  /** What counts when the voice sets nothing. */
  defaults: Record<string, unknown>;
  /** Settings of the format that this model does not get. */
  not_taken: string[];
  context_window?: number | null;
  /** Its server has a public address. Null: unknown. */
  outside: boolean | null;
  /** Why it cannot be chosen. */
  problem: string | null;
}

export interface VoiceGateway {
  label: string | null;
  models: InstalledVoice[];
  /** Whether it can speak with three models of a person's choice. Null: it did not answer. */
  own_voices: boolean | null;
}

export interface InstalledVoice {
  id: string;
  label: string;
  description: string | null;
  /** Its three models in the stored form. Null: it cannot be copied. */
  engine: OwnVoiceEngine | null;
  /** What a person must still choose in a copy. */
  problem: string | null;
  /** What else its operator set and a copy does not have, by the operator's names. */
  not_copied: string[];
}

/** One row of `GET /api/experts?driver=live`. */
export interface Voice {
  id: string;
  name: string;
  display_name: string;
  description: string;
  owner_id?: string | null;
  /** The stored resource: what the editor opens and saves. */
  manifest_uid?: string | null;
  engine?: Partial<VoiceEngine> | Partial<OwnVoiceEngine> | null;
  /** Where it is stored. Absent on a server that does not say. */
  scope?: ResourceScope | null;
  /** Everybody may use it, wherever it is stored. */
  is_global?: boolean;
}

/** What a voice says of itself beside its document (`GET /api/experts/{id}`). */
export interface VoiceDetails {
  /** What names it; null from a server that does not say. */
  uses: VoiceUse[] | null;
  /** What is wrong with it as it is stored. */
  warnings: string[];
  /** Everybody may use it. */
  shared: boolean;
  owner: string | null;
  /** What it is made of, and its text. */
  live: VoiceLive | null;
}

/** What naming a voice for the whole installation takes: a live voice model, or a stored voice. */
export type DefaultVoiceChoice = {model: string} | {expert: string};

/** One of the two voices of the installation, as it is set. */
export interface DefaultVoice {
  model: string | null;
  expert: string | null;
  name: string | null;
  /** Why it cannot speak now. */
  problem: string | null;
}

/** A line, and when the backup voice can go on there: at any time, before the greeting only, or not at all. */
export interface BackupLine {
  id: string;
  name: string;
  helps: 'always' | 'start' | 'never';
  problem: string | null;
}

/** `GET /api/admin/providers/defaults/live-voices`. */
export interface DefaultVoices {
  live_voice: DefaultVoice | null;
  live_voice_fallback: (DefaultVoice & {lines: BackupLine[]}) | null;
  /** The talks in which the backup had to go on. */
  backup_helped_7_days: number;
}

/** What names a voice (`GET /api/experts/{id}`, and the 409 of a delete). */
export interface VoiceUse {
  type: string;
  id: string;
  label: string;
}

export interface VoiceDocument extends ResourceDocument {
  kind: 'Expert';
  spec: {
    runtime: {
      adapter: string;
      /** `test`: what the voice is tried out with (`shared/live_voice/tryout.py`). */
      config: {
        config: {driver: 'live'; live: {engine: VoiceEngine | OwnVoiceEngine; prompt?: string; test?: Record<string, unknown>}};
        [key: string]: unknown;
      };
      [key: string]: unknown;
    };
    [key: string]: unknown;
  };
}

export type VoiceItem = ResourceItem<VoiceDocument>;

/** The block of a voice: what a test of it needs, stored or not. */
export type VoiceLive = VoiceDocument['spec']['runtime']['config']['config']['live'];

/** `POST /api/experts/voice-tests/talk`. */
export interface VoiceTalkStart {
  transport: LiveTalkTransport;
  /** How long the stand-in for the agent waits with its answer. */
  delay_s: number;
  /** The server ends the talk after this. */
  max_duration_s: number;
}

/** The characters all texts of a talk share, SRW's rules included
 *  (`services/live/instructions.py::MAX_INSTRUCTION_CHARS`). */
export const MAX_VOICE_TEXT = 48_000;

/** Whether a voice is put together from three models. */
export function hasStages(engine: object | null | undefined): engine is OwnVoiceEngine {
  return !!engine && VOICE_STAGES.some((stage) => stage in engine);
}

/** Whether a live voice model is GPT-Live; every other one is a voice of the
 *  gateway (`services/live/instructions.py::is_gpt_live`). */
export function isGptLive(model: string | null | undefined): boolean {
  return (model ?? '').trim().toLowerCase().startsWith('gpt-live');
}
