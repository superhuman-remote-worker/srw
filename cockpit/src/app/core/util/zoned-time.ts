/**
 * Clock times in a named time zone, for work that starts at a set time.
 *
 * A time travels as the clock shows it ("2027-01-15T15:00") with the zone beside
 * it; the server works out the moment. The browser only shows and compares clock
 * times, so nothing here does zone arithmetic.
 */

/** The browser's own zone; UTC when it won't say. */
export function browserTimezone(): string {
  try {
    return Intl.DateTimeFormat().resolvedOptions().timeZone || 'UTC';
  } catch {
    return 'UTC';
  }
}

/** Every zone the browser knows, with `first` (the likely ones) on top. */
export function timezoneChoices(first: readonly (string | null | undefined)[]): string[] {
  let known: string[] = [];
  try {
    known = Intl.supportedValuesOf('timeZone');
  } catch {
    // An older browser: the likely ones still work.
  }
  return [...new Set([...first.filter((zone): zone is string => !!zone), 'UTC', ...known])];
}

/** What a clock in `zone` shows at `at`: `2027-01-15T15:00`. */
export function wallClock(at: Date, zone: string): string {
  const parts = new Intl.DateTimeFormat('en-CA', {
    timeZone: zone,
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
    hour: '2-digit',
    minute: '2-digit',
    hourCycle: 'h23',
  }).formatToParts(at);
  const part = (type: string) => parts.find((p) => p.type === type)?.value ?? '00';
  return `${part('year')}-${part('month')}-${part('day')}T${part('hour')}:${part('minute')}`;
}

/** What the clock in the job's own zone shows when it starts, whether it was planned by clock time or by delay. */
export function startClock(job: {start_at: string; start_local: string | null; timezone: string}): string {
  return job.start_local?.slice(0, 16) ?? wallClock(new Date(job.start_at), job.timezone);
}

/** A full hour one to two hours ahead in `zone`, to start a choice from. */
export function nextFullHour(zone: string, now = new Date()): string {
  return `${wallClock(new Date(now.getTime() + 2 * 3_600_000), zone).slice(0, 13)}:00`;
}

/** `2027-01-15T15:00` as "Friday, January 15, 2027 at 3:00 PM". Empty when it is no time. */
export function wallClockInWords(local: string, lang: string): string {
  const at = Date.parse(`${local.slice(0, 16)}:00Z`);
  if (Number.isNaN(at)) return '';
  return new Intl.DateTimeFormat(lang, {dateStyle: 'full', timeStyle: 'short', timeZone: 'UTC'}).format(at);
}

/** How far away `iso` is: "in 2 days", "in 5 minutes". */
export function awayInWords(iso: string, lang: string, now = new Date()): string {
  const minutes = Math.round((Date.parse(iso) - now.getTime()) / 60_000);
  if (Number.isNaN(minutes)) return '';
  const words = new Intl.RelativeTimeFormat(lang, {numeric: 'always'});
  if (Math.abs(minutes) < 120) return words.format(minutes, 'minute');
  if (Math.abs(minutes) < 48 * 60) return words.format(Math.round(minutes / 60), 'hour');
  return words.format(Math.round(minutes / (24 * 60)), 'day');
}
