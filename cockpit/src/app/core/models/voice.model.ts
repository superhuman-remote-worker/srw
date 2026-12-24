/** Stored voices (experts with `driver: live`), as `/api/experts?driver=live`
 *  lists them and `/api/manifests/apply` stores them.
 *  Fields: `src/shared/runtime/live/live_block.py`. */
import type {LiveTalkTransport} from '../audio/live-talk-client';
import {ResourceDocument, ResourceItem, ResourceScope} from './workspace-template.model';

export type SpeechEagerness = 'low' | 'medium' | 'high';

/** What a voice is made of: one model that hears and speaks. */
export interface VoiceEngine {
  model: string;
  voice?: string;
  /** What a person reads instead of `voice`. */
  voice_label?: string;
  speech_eagerness?: SpeechEagerness;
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
  engine?: Partial<VoiceEngine> | null;
  /** Where it is stored. Absent on a server that does not say. */
  scope?: ResourceScope | null;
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
        config: {driver: 'live'; live: {engine: VoiceEngine; prompt?: string; test?: Record<string, unknown>}};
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

/** Whether a live voice model is GPT-Live; every other one is a voice of the
 *  gateway (`services/live/instructions.py::is_gpt_live`). */
export function isGptLive(model: string | null | undefined): boolean {
  return (model ?? '').trim().toLowerCase().startsWith('gpt-live');
}
