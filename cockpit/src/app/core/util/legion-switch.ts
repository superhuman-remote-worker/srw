/**
 * The legion switch: whether the New chat screen shows the user's legion or
 * the starter prompts (legion_view_on_the_new_chat_landing.md § The switch).
 *
 * The choice lives on the account (`users.settings.legion_view`, on unless it
 * says `false`), and `SettingsService` mirrors it to this device's
 * localStorage whenever the preferences load or the user flips the switch, so
 * the landing can decide at its first paint instead of waiting for the load.
 * Kept apart from the settings page so the landing imports it alone.
 */

/** The localStorage key of the mirror: `'true'` or `'false'`. */
export const LEGION_VIEW_MIRROR_KEY = 'cockpit:legionView';

/** What the New chat screen does: show the legion, show the starter prompts,
 * or wait for the account's answer (a first visit on this device). */
export type LegionDecision = 'on' | 'off' | 'wait';

/**
 * Decide the switch. Once the preferences have loaded (`loaded`, also after a
 * failed load) the account's value wins, on unless it is `false`. Before
 * that the mirror decides (`'false'` off, `'true'` on), and with no mirror the
 * screen waits for the load.
 */
export function legionDecision(
  mirror: string | null,
  loaded: boolean,
  value: boolean | null | undefined,
): LegionDecision {
  if (loaded) return value === false ? 'off' : 'on';
  if (mirror === 'false') return 'off';
  if (mirror === 'true') return 'on';
  return 'wait';
}

/** The mirror as stored on this device, or null (none, or storage blocked). */
export function readLegionMirror(): string | null {
  try {
    return localStorage.getItem(LEGION_VIEW_MIRROR_KEY);
  } catch {
    return null;
  }
}

/** Store the switch on this device. */
export function writeLegionMirror(on: boolean): void {
  restoreLegionMirror(String(on));
}

/** Put back a mirror read earlier with `readLegionMirror` (null removes it). */
export function restoreLegionMirror(raw: string | null): void {
  try {
    if (raw === null) localStorage.removeItem(LEGION_VIEW_MIRROR_KEY);
    else localStorage.setItem(LEGION_VIEW_MIRROR_KEY, raw);
  } catch {
    // Storage blocked (private mode, quota): the account still decides once
    // the preferences load.
  }
}
