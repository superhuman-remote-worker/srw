import type {TranslocoService} from '@jsverse/transloco';
import {VoiceProblem} from './voice-stages';

/** What is wrong with a value, in the person's language: "From 0.7 to 1.2." */
export function problemText(transloco: TranslocoService, {reason, min, max, line}: VoiceProblem): string {
  const numbers = new Intl.NumberFormat(transloco.getActiveLang(), {maximumFractionDigits: 6});
  const kind = reason === 'out_of_range' && max === undefined ? 'too_small' : reason;
  const text = transloco.translate(`voicePipelines.problem.${kind}`, {
    min: min === undefined ? '' : numbers.format(min), max: max === undefined ? '' : numbers.format(max),
  });
  return line ? transloco.translate('voicePipelines.problem.line', {line, problem: text}) : text;
}

/** The person's language as a voice names it (`de`, `en`). */
export function voiceLanguage(transloco: TranslocoService): string {
  return transloco.getActiveLang().split('-')[0];
}
