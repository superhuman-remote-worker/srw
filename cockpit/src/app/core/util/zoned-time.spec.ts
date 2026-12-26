import {describe, expect, it} from 'vitest';
import {awayInWords, nextFullHour, timezoneChoices, wallClock, wallClockInWords} from './zoned-time';

const NOW = new Date('2027-01-14T22:40:00Z');

describe('zoned time', () => {
  it('reads the clock of a zone, also across midnight', () => {
    expect(wallClock(NOW, 'Europe/Berlin')).toBe('2027-01-14T23:40');
    expect(wallClock(NOW, 'Asia/Tokyo')).toBe('2027-01-15T07:40');
    expect(wallClock(new Date('2027-01-14T23:00:00Z'), 'Europe/Berlin')).toBe('2027-01-15T00:00');
  });

  it('starts a choice on a full hour one to two hours ahead', () => {
    expect(nextFullHour('Europe/Berlin', NOW)).toBe('2027-01-15T01:00');
    expect(nextFullHour('Asia/Kolkata', NOW)).toBe('2027-01-15T06:00');
  });

  it('says a clock time in the language of the page, whatever the browser zone', () => {
    expect(wallClockInWords('2027-01-15T15:00:00', 'de-DE')).toBe('Freitag, 15. Januar 2027 um 15:00');
    expect(wallClockInWords('2027-01-15T15:00', 'en')).toMatch(/^Friday, January 15, 2027 at 3:00\sPM$/);
    expect(wallClockInWords('T15:00', 'en')).toBe('');
  });

  it('says how far away it is', () => {
    expect(awayInWords('2027-01-14T23:25:00Z', 'en', NOW)).toBe('in 45 minutes');
    expect(awayInWords('2027-01-15T08:40:00Z', 'en', NOW)).toBe('in 10 hours');
    expect(awayInWords('2027-01-21T22:40:00Z', 'de-DE', NOW)).toBe('in 7 Tagen');
  });

  it('offers the likely zones first and each once', () => {
    const zones = timezoneChoices(['Europe/Berlin', null, 'Europe/Berlin', 'Asia/Tokyo']);
    expect(zones.slice(0, 3)).toEqual(['Europe/Berlin', 'Asia/Tokyo', 'UTC']);
    expect(new Set(zones).size).toBe(zones.length);
    expect(zones).toContain('America/New_York');
  });
});
