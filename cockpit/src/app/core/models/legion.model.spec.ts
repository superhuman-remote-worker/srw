import {describe, expect, it} from 'vitest';
import fixture from './fixtures/legion.json';
import {
  LEGION_STATES,
  centuryKey,
  isLegionRead,
  isRinged,
  type LegionAutomationUnit,
  type LegionCentury,
  type LegionJobUnit,
  type LegionModel,
  type LegionOfficer,
  type LegionRead,
  type LegionSessionUnit,
  type LegionTotals,
} from './legion.model';

/**
 * The committed wire fixture (`tests/test_legion_wire.py` pins the server to
 * it) has exactly the fields these types declare: a field the server adds or
 * drops fails here, not in a browser. The key lists are typed against the
 * interfaces, so a type change without a fixture change fails `tsc` too.
 */
const READ_KEYS: (keyof LegionRead)[] = ['generated_at', 'view', 'totals', 'projects_total', 'models', 'centuries'];
const TOTALS_KEYS: (keyof LegionTotals)[] = ['units', 'officers', 'working', 'waiting', 'standing_by', 'paused'];
const MODEL_KEYS: (keyof LegionModel)[] = ['label', 'maker', 'color', 'in_catalog'];
const CENTURY_KEYS: (keyof LegionCentury)[] = ['project_id', 'project_name', 'owner_name', 'officer', 'units', 'more'];
const OFFICER_KEYS: (keyof LegionOfficer)[] = [
  'thread_id', 'state', 'detail', 'model', 'since', 'next_wake_at', 'can_open_session',
];
const COMMON = ['kind', 'id', 'title', 'state', 'detail', 'model', 'since'] as const;
const UNIT_KEYS = {
  job: [...COMMON, 'workspace'] satisfies (keyof LegionJobUnit)[],
  automation: [...COMMON, 'next_run_at', 'last_status', 'job_id', 'workspace'] satisfies (keyof LegionAutomationUnit)[],
  session: [...COMMON, 'workspace'] satisfies (keyof LegionSessionUnit)[],
};

const sorted = (keys: readonly string[]) => [...keys].sort();

describe('legion.model against fixtures/legion.json', () => {
  const read = fixture as Record<string, unknown>;

  it('has the read, totals and model fields the types declare', () => {
    expect(sorted(Object.keys(read))).toEqual(sorted(READ_KEYS));
    expect(sorted(Object.keys(read['totals'] as object))).toEqual(sorted(TOTALS_KEYS));
    for (const model of Object.values(read['models'] as Record<string, object>)) {
      expect(sorted(Object.keys(model))).toEqual(sorted(MODEL_KEYS));
      expect(sorted(Object.keys((model as LegionModel).color))).toEqual(['custom', 'default']);
    }
  });

  it('has the century, officer and per-kind unit fields the types declare', () => {
    for (const century of fixture.centuries) {
      expect(sorted(Object.keys(century))).toEqual(sorted(CENTURY_KEYS));
      expect(sorted(Object.keys(century.more))).toEqual(['by_state', 'count']);
      if (century.officer) expect(sorted(Object.keys(century.officer))).toEqual(sorted(OFFICER_KEYS));
      for (const unit of century.units as Array<{kind: keyof typeof UNIT_KEYS}>) {
        expect(UNIT_KEYS[unit.kind], unit.kind).toBeDefined();
        expect(sorted(Object.keys(unit))).toEqual(sorted(UNIT_KEYS[unit.kind]));
      }
    }
  });

  it('uses only the four wire states and the workspace words', () => {
    const states = new Set<string>(LEGION_STATES);
    for (const century of fixture.centuries) {
      if (century.officer) expect(states.has(century.officer.state)).toBe(true);
      for (const unit of century.units) {
        expect(states.has(unit.state)).toBe(true);
        expect([null, 'asleep', 'waking', 'releasing', 'held', 'volume_missing', 'volume_replaced'])
          .toContain(unit.workspace);
      }
    }
  });

  it('is the read', () => {
    expect(isLegionRead(fixture)).toBe(true);
  });
});

describe('isLegionRead', () => {
  it.each([
    ['an HTML page', '<!doctype html><html></html>'],
    ['null', null],
    ['an error body', {detail: 'Not Found'}],
    ['centuries that are not a list', {...fixture, centuries: {}}],
    ['a century without units', {...fixture, centuries: [{...fixture.centuries[0], units: null}]}],
  ])('refuses %s', (_name, body) => {
    expect(isLegionRead(body)).toBe(false);
  });

  it('accepts an empty legion', () => {
    expect(isLegionRead({...fixture, projects_total: 0, centuries: []})).toBe(true);
  });
});

describe('helpers', () => {
  it('keys "No project" as none', () => {
    expect(centuryKey({project_id: null})).toBe('none');
    expect(centuryKey({project_id: 'p-1'})).toBe('p-1');
  });

  it('rings working and waiting only', () => {
    expect(LEGION_STATES.filter(isRinged)).toEqual(['waiting', 'working']);
  });
});
