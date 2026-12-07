/**
 * Model colours (legion view, § Model colour). Every catalog model has a
 * colour: the admin's own `#rrggbb`, used as it is in both themes, or one of
 * eight default keys, which each theme renders through its own `--model-<key>`
 * token (`styles/themes/_theme-config.scss`). A model's default key comes
 * from its maker (`src/shared/model_makers.py` on the server); a unit with no
 * known model has the key `none`. The server sends keys, never per-theme hex,
 * and the keys are part of the API contract (additive changes only).
 */

/** The eight default keys, in the server's order (`DEFAULT_COLOR_KEYS`). */
export const MODEL_COLOR_KEYS = ['copper', 'lapis', 'grey', 'ink', 'teal', 'violet', 'mauve', 'olive'] as const;

export type ModelColorKey = (typeof MODEL_COLOR_KEYS)[number];

/** A default key, or `none` for a unit whose model is not known. */
export type ModelDefaultColorKey = ModelColorKey | 'none';

/** The maker codes the server sends (`MAKERS`); display names are `models.maker.<code>`. */
export const MODEL_MAKERS = [
  'anthropic',
  'deepseek',
  'openai',
  'moonshot',
  'google',
  'qwen',
  'minimax',
  'zai',
  'meta',
  'mistral',
  'xai',
] as const;

export type ModelMaker = (typeof MODEL_MAKERS)[number];

/**
 * A model's colour as the legion read sends it: `custom` is the admin's hex
 * (null otherwise); `default` is the key that applies when `custom` is null,
 * which is the admin's preset key when one was picked.
 */
export interface ModelColor {
  custom: string | null;
  default: ModelDefaultColorKey | string;
}

const HEX = /^#[0-9a-f]{6}$/i;

export function isModelColorKey(value: unknown): value is ModelColorKey {
  return typeof value === 'string' && (MODEL_COLOR_KEYS as readonly string[]).includes(value);
}

export function isModelMaker(value: unknown): value is ModelMaker {
  return typeof value === 'string' && (MODEL_MAKERS as readonly string[]).includes(value);
}

/** True for a `#rrggbb` colour, either case. */
export function isHexColor(value: unknown): value is string {
  return typeof value === 'string' && HEX.test(value);
}

/**
 * What an admin typed as a colour, as the lower-case `#rrggbb` the server
 * stores, or null when it is not one. The `#` may be left out.
 */
export function parseHexColor(text: string): string | null {
  const trimmed = text.trim();
  const hex = trimmed.startsWith('#') ? trimmed : `#${trimmed}`;
  return isHexColor(hex) ? hex.toLowerCase() : null;
}

/**
 * The CSS colour to paint a model with: the custom hex as it is, else the
 * theme token of its key. A key this Cockpit does not know (a newer server)
 * paints as `none`.
 */
export function modelColorVar(color: ModelColor): string {
  if (isHexColor(color.custom)) return color.custom.toLowerCase();
  const key = isModelColorKey(color.default) ? color.default : 'none';
  return `var(--model-${key})`;
}

/**
 * A catalog row's colour in the legion's shape. `color` is the stored value
 * (a hex, a key, or null for the maker's default); `default_color` is the key
 * that applies when it is null.
 */
export function catalogModelColor(row: {color?: string | null; default_color?: string | null}): ModelColor {
  const stored = row.color ?? null;
  if (isHexColor(stored)) return {custom: stored.toLowerCase(), default: row.default_color ?? 'none'};
  if (isModelColorKey(stored)) return {custom: null, default: stored};
  return {custom: null, default: row.default_color ?? 'none'};
}

/** The i18n key of a maker's display name ("Anthropic"). */
export function modelMakerKey(maker: ModelMaker): string {
  return `models.maker.${maker}`;
}

/** The i18n key of a default colour's name ("Copper"). */
export function modelColorKeyName(key: ModelColorKey): string {
  return `models.color.${key}`;
}
