/** A voice tried out in writing, `/api/experts/voice-tests` (docs/voice-gateway.md,
 *  "Trying a voice out" and "A quick look at each server").
 *  Fields of `live.test`: `src/shared/live_voice/tryout.py`. */

/** Whether the voice has to ask the agent for what a caller says. */
export type Handover = 'must' | 'must_not' | 'either';
export const HANDOVERS: readonly Handover[] = ['must', 'must_not', 'either'];

export interface VoiceSituation {
  say: string;
  handover: Handover;
  /** Each has to be in what the caller hears; `a|b` for either. */
  must_say?: string[];
  must_not_say?: string[];
  /** What comes back when the voice asks the agent. */
  answer?: string;
}

/** One of: an example SRW ships, a live automation of the tester, own texts. */
export interface VoiceTestKnows {
  example?: string;
  automation?: string;
  persona?: string;
  facts?: string;
  greeting?: string;
}

/** `live.test`: what a voice is tried out with. A type and no interface, so that it is a plain record too. */
export type VoiceTest = {
  knows?: VoiceTestKnows;
  situations?: VoiceSituation[];
  /** Prepared answers for a talk, by the words of the caller. */
  answers?: {keywords: string[]; answer: string}[];
  /** The answer when no other fits. */
  answer?: string;
};

export interface VoiceTestExample {
  name: string;
  title: string;
  language: string;
  test: VoiceTest;
}

export interface VoiceTestExamples {
  examples: VoiceTestExample[];
  /** How often each situation is asked when nobody says it. */
  runs: number;
  max_runs: number;
}

export type VoiceTestMode = 'situations' | 'quick';
export type VoiceTestStepName = 'speak' | 'hear' | 'answer' | 'hand_over';

export interface VoiceTestStarted {
  type: 'started';
  /** How many situations are asked, and how often each. */
  situations?: number;
  runs?: number;
  max_duration_s: number;
  /** What this test says nothing about. */
  not_tested: string[];
}

/** What the voice did with a caller's words. */
export type VoiceTestGot = 'handed_over' | 'answered' | 'silent' | 'failed';

/** One situation once. */
export interface VoiceTestAnswer {
  type: 'run';
  situation: number;
  run: number;
  got: VoiceTestGot;
  /** Null: the model did not answer, so there is nothing to judge. */
  right: boolean | null;
  why?: {code: string; word?: string}[];
  said?: string;
  request?: string | null;
  /** What the caller was told once the agent's answer was there. */
  relayed?: string | null;
  asked_back?: boolean;
  /** Faults of the wording. They do not make a run wrong. */
  remarks?: string[];
  /** The model said it would look and forgot to ask; SRW asked for it. */
  repaired?: boolean;
  seconds: number;
  kind?: string;
}

/** One step of the quick check. */
export interface VoiceTestStep {
  type: 'step';
  step: VoiceTestStepName;
  stage: 'stt' | 'llm' | 'tts';
  /** Null: the step was left out. */
  seconds: number | null;
  right: boolean | null;
  kind?: string;
  first_s?: number;
  heard?: string;
  said?: string;
  got?: VoiceTestGot;
  request?: string | null;
  repaired?: boolean;
}

export interface VoiceTestFinished {
  type: 'finished';
  /** `here`: the person stopped it. */
  reason: 'done' | 'call' | 'time' | 'voice_failed' | 'stopped' | 'here';
  seconds?: number;
  /** Of `voice_failed`, when a request failed: how, and whose. */
  kind?: string;
  stage?: 'stt' | 'llm' | 'tts';
}

export type VoiceTestLine = VoiceTestStarted | VoiceTestAnswer | VoiceTestStep | VoiceTestFinished;

/** Why a test did not begin. */
export interface VoiceTestRefusal {
  code?: string;
  message?: string;
  /** What of the draft it is about: `live.engine.llm.model`. */
  field?: string;
}
