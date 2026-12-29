import {CatalogRowPrices} from '../../../core/models/api.model';

/**
 * Two keys of a catalog row's `params_json` that the catalog page edits: the
 * row's own request fields (`shared/request_fields.py`) and its own token price
 * (`orchestrator/services/openrouter_pricing.py`). PATCH replaces `params_json`
 * wholesale, so every helper here keeps the keys it does not know.
 */

type Params = Record<string, unknown>;

const REQUEST_FIELDS_KEY = 'request_fields';
const ROW_PRICES_KEY = 'rate_usd_per_million_tokens';

function isObject(value: unknown): value is Params {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

/** `params` with `key` set, or without it; a row left with no key goes back to SQL NULL. */
function withKey(params: Params | null, key: string, value: unknown): Params | null {
  const next: Params = {...(params ?? {})};
  if (value === null) delete next[key];
  else next[key] = value;
  return Object.keys(next).length ? next : null;
}

/** Whether the row adds fields to its requests. */
export function hasRequestFields(params: Params | null): boolean {
  const stored = params?.[REQUEST_FIELDS_KEY];
  return isObject(stored) ? Object.keys(stored).length > 0 : !!stored;
}

/** The row's request fields as the text the form shows ('' when there are none). */
export function requestFieldsText(params: Params | null): string {
  return hasRequestFields(params) ? JSON.stringify(params?.[REQUEST_FIELDS_KEY], null, 2) : '';
}

/** What was typed: the fields, null for none, or not a JSON object at all. */
export function parseRequestFields(text: string): {ok: true; fields: Params | null} | {ok: false} {
  if (!text.trim()) return {ok: true, fields: null};
  try {
    const value: unknown = JSON.parse(text);
    if (!isObject(value)) return {ok: false};
    return {ok: true, fields: Object.keys(value).length ? value : null};
  } catch {
    return {ok: false};
  }
}

export function mergeRequestFields(params: Params | null, fields: Params | null): Params | null {
  return withKey(params, REQUEST_FIELDS_KEY, fields);
}

/** The own-price fields as typed, in USD per million tokens. */
export interface RowPricesDraft {
  input: string;
  cachedInput: string;
  cacheWrite: string;
  output: string;
}

/** The row's own price, or null when it has none. */
export function rowPricesOf(params: Params | null): CatalogRowPrices | null {
  const stored = params?.[ROW_PRICES_KEY];
  return isObject(stored) ? (stored as unknown as CatalogRowPrices) : null;
}

export function rowPricesDraft(params: Params | null): RowPricesDraft {
  const prices = rowPricesOf(params);
  const text = (value: number | undefined) => (value == null ? '' : String(value));
  return {
    input: text(prices?.input),
    cachedInput: text(prices?.cached_input),
    cacheWrite: text(prices?.cache_write),
    output: text(prices?.output),
  };
}

/** The typed prices, or null when one is no number or input or output is missing. */
export function parseRowPrices(draft: RowPricesDraft): CatalogRowPrices | null {
  const typed: [keyof CatalogRowPrices, string][] = [
    ['input', draft.input],
    ['cached_input', draft.cachedInput],
    ['cache_write', draft.cacheWrite],
    ['output', draft.output],
  ];
  const prices: Partial<CatalogRowPrices> = {};
  for (const [name, raw] of typed) {
    const text = raw.trim();
    if (!text) continue;
    if (!/^\d+(\.\d+)?$/.test(text)) return null;
    prices[name] = Number(text);
  }
  const {input, output} = prices;
  return input == null || output == null ? null : {...prices, input, output};
}

/** Set the row's own price, which replaces an OpenRouter id; null removes only the price. */
export function mergeRowPrices(params: Params | null, prices: CatalogRowPrices | null): Params | null {
  const next = withKey(params, ROW_PRICES_KEY, prices);
  return prices ? withKey(next, 'pricing_id', null) : next;
}
