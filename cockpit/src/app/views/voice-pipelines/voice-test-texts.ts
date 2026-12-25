import type {TranslocoService} from '@jsverse/transloco';
import {VoiceLive, VoiceStage, hasStages} from '../../core/models/voice.model';
import type {VoiceTestRefusal} from '../../core/models/voice-test.model';

const ROOT = 'voicePipelines.test';
/** What the operator of an installed voice has to look at: a person here cannot change it. */
const OPERATORS = new Set(['key_refused', 'not_found', 'refused', 'not_reached', 'not_audio', 'unreadable']);

/** The text of a key, or null when this Cockpit does not know it: a newer server may say more. */
export function textOf(transloco: TranslocoService, key: string, values?: Record<string, unknown>): string | null {
  const text = transloco.translate(key, values);
  return text === key ? null : text;
}

/** Why a test did not begin: in the person's language where it is known, else as the server says it. */
export function refusalText(transloco: TranslocoService, {code, message}: VoiceTestRefusal): string {
  return (code && textOf(transloco, `${ROOT}.refused.${code}`)) || message || transloco.translate(`${ROOT}.refused.unknown`);
}

/** The model of a stage as the voice names it; an installed voice has only its own name. */
export function modelOfStage({engine}: VoiceLive, stage: VoiceStage): string {
  return hasStages(engine) ? engine[stage].model : engine.model;
}

/** A failed request: which model, what happened, and what to do. */
export function failureText(transloco: TranslocoService, kind: string | undefined, stage: VoiceStage, live: VoiceLive): string {
  const known = kind && textOf(transloco, `${ROOT}.failed.${kind}`) ? kind : 'error';
  const todo = !hasStages(live.engine) && OPERATORS.has(known) ? `${ROOT}.installedTodo` : `${ROOT}.todo.${known}`;
  return `${transloco.translate(`${ROOT}.failed.${known}`, {model: modelOfStage(live, stage)})} ${transloco.translate(todo)}`;
}

/** "0.4", "0,4". */
export function seconds(transloco: TranslocoService, value: number): string {
  return new Intl.NumberFormat(transloco.getActiveLang(), {minimumFractionDigits: 1, maximumFractionDigits: 1}).format(value);
}
