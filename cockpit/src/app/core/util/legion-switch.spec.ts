import {afterEach, beforeEach, describe, expect, it, vi} from 'vitest';
import {
  LEGION_VIEW_MIRROR_KEY,
  legionDecision,
  readLegionMirror,
  restoreLegionMirror,
  writeLegionMirror,
  type LegionDecision,
} from './legion-switch';

describe('legionDecision', () => {
  // mirror × loaded × the account's value → what the New chat screen does.
  const cases: [string | null, boolean, boolean | null | undefined, LegionDecision][] = [
    // Before the preferences load, the mirror decides; with none, wait.
    ['true', false, undefined, 'on'],
    ['false', false, undefined, 'off'],
    [null, false, undefined, 'wait'],
    ['junk', false, undefined, 'wait'],
    // A value seen before the load does not count (the signal starts empty).
    [null, false, false, 'wait'],
    ['true', false, false, 'on'],
    // Once loaded the account wins over the mirror either way.
    ['true', true, false, 'off'],
    ['false', true, true, 'on'],
    [null, true, false, 'off'],
    [null, true, true, 'on'],
    ['false', true, false, 'off'],
    ['true', true, true, 'on'],
    // An absent or cleared key is on; so is a failed load (nothing known).
    ['false', true, undefined, 'on'],
    ['false', true, null, 'on'],
    [null, true, undefined, 'on'],
    ['true', true, undefined, 'on'],
  ];

  it.each(cases)('mirror %s, loaded %s, value %s → %s', (mirror, loaded, value, expected) => {
    expect(legionDecision(mirror, loaded, value)).toBe(expected);
  });
});

describe('the legion mirror', () => {
  beforeEach(() => localStorage.clear());
  afterEach(() => {
    localStorage.clear();
    vi.restoreAllMocks();
  });

  it('writes and reads the switch under cockpit:legionView', () => {
    expect(readLegionMirror()).toBeNull();
    writeLegionMirror(false);
    expect(localStorage.getItem(LEGION_VIEW_MIRROR_KEY)).toBe('false');
    expect(readLegionMirror()).toBe('false');
    writeLegionMirror(true);
    expect(readLegionMirror()).toBe('true');
  });

  it('restores an earlier read, removing the key when there was none', () => {
    writeLegionMirror(false);
    restoreLegionMirror(null);
    expect(localStorage.getItem(LEGION_VIEW_MIRROR_KEY)).toBeNull();
    restoreLegionMirror('true');
    expect(readLegionMirror()).toBe('true');
  });

  it('reads nothing and writes nothing when storage is blocked', () => {
    vi.spyOn(Storage.prototype, 'getItem').mockImplementation(() => {
      throw new Error('blocked');
    });
    vi.spyOn(Storage.prototype, 'setItem').mockImplementation(() => {
      throw new Error('blocked');
    });
    expect(readLegionMirror()).toBeNull();
    expect(() => writeLegionMirror(true)).not.toThrow();
  });
});
