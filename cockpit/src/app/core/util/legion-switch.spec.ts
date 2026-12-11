import {afterEach, beforeEach, describe, expect, it, vi} from 'vitest';
import {
  LEGION_VIEW_MIRROR_KEY,
  legionDecision,
  readLegionMirror,
  restoreLegionMirror,
  writeLegionMirror,
  type LegionDecision,
  type PreferencesLoad,
} from './legion-switch';

describe('legionDecision', () => {
  // mirror × load × the account's value → what the New chat screen does.
  const cases: [string | null, PreferencesLoad, boolean | null | undefined, LegionDecision][] = [
    // Before the preferences load, the mirror decides; with none, wait.
    ['true', 'pending', undefined, 'on'],
    ['false', 'pending', undefined, 'off'],
    [null, 'pending', undefined, 'wait'],
    ['junk', 'pending', undefined, 'wait'],
    // A value seen before the load does not count (the signal starts empty).
    [null, 'pending', false, 'wait'],
    ['true', 'pending', false, 'on'],
    // Once the account answered it wins over the mirror either way.
    ['true', 'answered', false, 'off'],
    ['false', 'answered', true, 'on'],
    [null, 'answered', false, 'off'],
    [null, 'answered', true, 'on'],
    ['false', 'answered', false, 'off'],
    ['true', 'answered', true, 'on'],
    // An absent or cleared key in the answer is on, whatever the mirror says.
    ['false', 'answered', undefined, 'on'],
    ['false', 'answered', null, 'on'],
    [null, 'answered', undefined, 'on'],
    ['true', 'answered', undefined, 'on'],
    // A failed load says nothing about the account: the mirror decides, and
    // with no mirror the screen stops waiting and is on.
    ['false', 'failed', undefined, 'off'],
    ['true', 'failed', undefined, 'on'],
    [null, 'failed', undefined, 'on'],
    ['junk', 'failed', undefined, 'on'],
    // A value next to a failed load (the user flipped the switch meanwhile)
    // reached the mirror too; the mirror still decides.
    ['false', 'failed', false, 'off'],
    ['true', 'failed', true, 'on'],
  ];

  it.each(cases)('mirror %s, load %s, value %s → %s', (mirror, load, value, expected) => {
    expect(legionDecision(mirror, load, value)).toBe(expected);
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
