/**
 * What a model change does to the inference settings beside it.
 *
 * Temperature, top-p, top-k, the output limit and the like are only right for
 * the model family they were chosen for. A change to another family puts the
 * pinned ones back to the new model's defaults, says so and offers Undo. A
 * change within the family keeps them. A reasoning level goes only when the
 * new model does not offer it.
 *
 * A pin is either a pick made in the form (a control's signal) or a value the
 * form started from: the Expert template's own, or the running session's.
 * Picks are taken back when the model changes. The starting values are never
 * edited: whether each one still stands follows from the model, so going back
 * to the first model brings them back.
 */
import {signal, WritableSignal} from '@angular/core';
import type {ReasoningCapability} from '../../core/services/model.service';
import {detectModelFamily} from './agent-settings.types';
import {getSelectableReasoningOptions} from './reasoning-options';

/** The `llm` keys whose default the model family decides. */
export const FAMILY_SETTINGS = [
  'temperature',
  'top_p',
  'top_k',
  'max_output_tokens',
  'multimodal',
  'parallel_tool_calls',
  'reasoning_level',
] as const;
export type FamilySetting = (typeof FAMILY_SETTINGS)[number];

/** The controls that hold a pick, by `llm` key. */
export type InferencePicks = Partial<Record<FamilySetting, WritableSignal<any>>>;

/** The `llm` values the form started from, and the model they were set for. */
export interface StartingInference {
  model: string | null;
  llm: Record<string, unknown>;
}

export interface InferenceResetSource {
  /** The model that runs with the form as it is. */
  model: () => string | null;
  start: () => StartingInference;
  picks: () => InferencePicks;
  reasoning: () => Record<string, ReasoningCapability>;
}

export class InferenceReset {
  /** Picks taken back by a model change, with the model they were made for. */
  private readonly lost = signal<Partial<Record<FamilySetting, {value: unknown; model: string | null}>>>({});
  /** The user asked to keep the starting values with the model they are on. */
  private readonly keepStart = signal(false);

  constructor(private readonly source: InferenceResetSource) {}

  /** The starting values that still hold. */
  standing(): Record<string, unknown> {
    const dropped = new Set<string>(this.dropped());
    return Object.fromEntries(
      Object.entries(this.source.start().llm).filter(([key]) => !dropped.has(key)),
    );
  }

  /** The starting values the current model's defaults replace. */
  dropped(): FamilySetting[] {
    if (this.keepStart()) return [];
    const {model, llm} = this.source.start();
    return FAMILY_SETTINGS.filter((key) => llm[key] != null && !this.fits(key, llm[key], model));
  }

  /** `llm` keys to take out of the Expert the form started from: `null` clears
   *  a key, as in the server's merge. */
  cleared(): Record<string, unknown> {
    const picks = this.source.picks();
    const keys = this.dropped().filter((key) => (picks[key]?.() ?? null) === null);
    return keys.length ? {llm: Object.fromEntries(keys.map((key) => [key, null]))} : {};
  }

  /** What to tell the user, or null when the change reset nothing (more). */
  notice(): {count: number; model: string} | null {
    const model = this.source.model();
    const picks = this.source.picks();
    const keys = new Set([...this.dropped(), ...(Object.keys(this.lost()) as FamilySetting[])]);
    const count = [...keys].filter((key) => (picks[key]?.() ?? null) === null).length;
    return count && model ? {count, model} : null;
  }

  /** The model changed; `from` is the one that was in effect before. */
  modelChanged(from: string | null): void {
    this.keepStart.set(false);
    const picks = this.source.picks();
    const standing = this.standing();
    const lost = {...this.lost()};
    for (const key of FAMILY_SETTINGS) {
      const pick = picks[key];
      if (!pick) continue;
      const value: unknown = pick();
      const before = lost[key];
      if (value !== null && !this.fits(key, value, from)) {
        // The starting value holds again and is the same: nothing is lost.
        if (standing[key] !== value) lost[key] = {value, model: from};
        pick.set(null);
      } else if (value === null && before && this.fits(key, before.value, before.model)) {
        pick.set(before.value);
        delete lost[key];
      }
    }
    this.lost.set(lost);
  }

  /** The values come back as picks, so a running session is sent them too. A
   *  starting value the form has no control for simply stands again. */
  undo(): void {
    const picks = this.source.picks();
    const start = this.source.start().llm;
    const values: [FamilySetting, unknown][] = [
      ...(Object.entries(this.lost()) as [FamilySetting, {value: unknown}][])
        .map(([key, {value}]): [FamilySetting, unknown] => [key, value]),
      ...this.dropped().map((key): [FamilySetting, unknown] => [key, start[key]]),
    ];
    for (const [key, value] of values) {
      if ((picks[key]?.() ?? null) === null) picks[key]?.set(value);
    }
    this.lost.set({});
    this.keepStart.set(true);
  }

  /** The form starts over (another Expert, a reset, a fresh read). */
  clear(): void {
    this.lost.set({});
    this.keepStart.set(false);
  }

  /** Whether a value set for `from` also holds for the model in effect. */
  private fits(key: FamilySetting, value: unknown, from: string | null): boolean {
    const to = this.source.model();
    if (!to || (from && detectModelFamily(from) === detectModelFamily(to))) return true;
    if (key !== 'reasoning_level') return !from;
    const capability = this.source.reasoning()[to];
    return !capability || getSelectableReasoningOptions(capability).some((option) => option.value === value);
  }
}
