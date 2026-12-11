import {describe, expect, it} from 'vitest';
import en from '../../../assets/i18n/en.json';
import de from '../../../assets/i18n/de-DE.json';
import fixture from '../../core/models/fixtures/legion.json';
import type {LegionCentury, LegionRead} from '../../core/models/legion.model';
import {
  FRAME_LIST_DOTS,
  frameCounts,
  frameJobsTarget,
  frameListView,
  frameScrollTop,
  frameStateCounts,
  legionProjectParam,
  legionTotals,
} from './legion-list';
import type {Translate} from './legion-words';

const READ = fixture as unknown as LegionRead;
const PLATFORM = '22222222-2222-4222-8222-000000000001';
const BOB = '22222222-2222-4222-8222-000000000004';

/** transloco's lookup and `{{x}}` interpolation over a locale file. */
function translator(locale: object): Translate {
  return (key, params = {}) => {
    const value = key.split('.').reduce<unknown>((node, part) => (node as Record<string, unknown> | undefined)?.[part], locale);
    if (typeof value !== 'string') return key;
    return value.replace(/{{\s*(\w+)\s*}}/g, (_, name: string) => String(params[name] ?? ''));
  };
}

const t = translator(en);
const tDe = translator(de);

function century(key: string): LegionCentury {
  return READ.centuries.find((c) => (c.project_id ?? 'none') === key)!;
}

/** A frame's own list read: that one frame, as `project=<key>&dots=200` answers. */
function listRead(key: string, patch: Partial<LegionCentury> = {}): LegionRead {
  return {...READ, centuries: [{...century(key), ...patch}]};
}

describe('legionProjectParam', () => {
  it.each([
    [PLATFORM, PLATFORM],
    [PLATFORM.toUpperCase(), PLATFORM],
    [`  ${PLATFORM} `, PLATFORM],
    ['none', 'none'],
    ['NONE', 'none'],
    [' none ', 'none'],
    ['../me/legion', null],
    ['nobody', null],
    ['', null],
    [null, null],
    [undefined, null],
  ])('reads %j as %j', (raw, expected) => {
    expect(legionProjectParam(raw)).toBe(expected);
  });
});

describe('the counts', () => {
  it("counts a frame's drawn units and the ones `more` holds back, per state", () => {
    // Platform draws 3 waiting, 2 working, 4 standing by and holds back 8 standing by and 1 paused.
    expect(frameStateCounts(century(PLATFORM))).toEqual({waiting: 3, working: 2, standing_by: 12, paused: 1});
    expect(frameCounts(century(PLATFORM), t, 'en')).toEqual({
      units: '18 units',
      states: '3 waiting for you · 2 working · 12 standing by · 1 paused',
    });
  });

  it('names one unit in the singular and leaves out the states at zero', () => {
    expect(frameCounts(century('22222222-2222-4222-8222-000000000005'), t, 'en')).toEqual({
      units: '1 unit',
      states: '1 working',
    });
  });

  it('says the counts in German, singular and plural', () => {
    expect(frameCounts(century(PLATFORM), tDe, 'de-DE')).toEqual({
      units: '18 Einheiten',
      states: '3 warten auf Sie · 2 arbeiten · 12 in Bereitschaft · 1 pausiert',
    });
    expect(frameCounts(century('22222222-2222-4222-8222-000000000005'), tDe, 'de-DE')).toEqual({
      units: '1 Einheit',
      states: '1 arbeitet',
    });
  });

  it('formats large numbers in the locale', () => {
    const crowded: LegionCentury = {...century(PLATFORM), more: {count: 1187, by_state: {standing_by: 1187}}};
    expect(frameCounts(crowded, t, 'en').units).toBe('1,196 units');
    expect(frameCounts(crowded, tDe, 'de-DE').units).toBe('1.196 Einheiten');
  });

  it("totals every frame: projects, units, the states above zero, officers", () => {
    expect(legionTotals(READ, t, 'en')).toBe(
      '6 projects · 39 units · 8 waiting for you · 7 working · 20 standing by · 4 paused · 3 officers',
    );
    expect(legionTotals(READ, tDe, 'de-DE')).toBe(
      '6 Projekte · 39 Einheiten · 8 warten auf Sie · 7 arbeiten · 20 in Bereitschaft · 4 pausiert · 3 Offiziere',
    );
    const quiet: LegionRead = {
      ...READ,
      projects_total: 1,
      totals: {units: 1, officers: 0, working: 0, waiting: 0, standing_by: 1, paused: 0},
    };
    expect(legionTotals(quiet, t, 'en')).toBe('1 project · 1 unit · 1 standing by');
  });
});

describe("a frame's list", () => {
  it('reads up to 200 units, the read’s ceiling', () => {
    expect(FRAME_LIST_DOTS).toBe(200);
  });

  it('lists the officer first, then every unit in the server order, each opening where its dot does', () => {
    const view = frameListView(listRead(PLATFORM), PLATFORM, t, 'en');
    expect(view.rows.map((r) => r.id)).toEqual([
      `o:${PLATFORM}`,
      ...century(PLATFORM).units.map((u) => `u:${u.kind}:${u.id}`),
    ]);
    expect(view.rows[0]).toMatchObject({
      title: 'Officer of Platform',
      line: 'Claude Opus 5.5 · awake, working',
      ringed: true,
      target: {commands: ['/sessions', READ.centuries[2].officer!.thread_id], queryParams: null},
    });
    expect(view.rows[1]).toMatchObject({
      title: 'Reranker comparison',
      line: 'Session · DeepSeek V4.1 Flash · waits for your approval, workspace waking up',
      ringed: true,
      target: {commands: ['/sessions', '00000005-0000-4000-8000-000000000001'], queryParams: null},
    });
    const job = view.rows.find((r) => r.id === 'u:job:00000003-0000-4000-8000-000000000001')!;
    expect(job.target).toEqual({
      commands: ['/jobs'],
      queryParams: {search: '00000003-0000-4000-8000-000000000001', origin: 'all', job: '00000003-0000-4000-8000-000000000001'},
    });
    const queued = view.rows.find((r) => r.id === 'u:job:33333333-0000-4000-8000-000000000000')!;
    expect(queued.ringed).toBe(false);
    expect(queued.paint).toBe('var(--model-teal)');
  });

  it('ends in "and N more" with a link to the Jobs list for the project when the frame has more', () => {
    const view = frameListView(listRead(PLATFORM, {more: {count: 1031, by_state: {standing_by: 1031}}}), PLATFORM, t, 'en');
    expect(view.moreText).toBe('and 1,031 more: open the Jobs list');
    expect(view.jobs).toEqual({commands: ['/jobs'], queryParams: {project_id: PLATFORM, origin: 'all'}});
    expect(frameListView(listRead(PLATFORM), PLATFORM, tDe, 'de-DE').moreText).toBe(
      'und 9 weitere: Auftragsliste öffnen',
    );
  });

  it('has no "more" row when the list holds the whole frame', () => {
    expect(frameListView(listRead(BOB), BOB, t, 'en').moreText).toBeNull();
  });

  it('links "No project" to the Jobs list without a project', () => {
    expect(frameJobsTarget('none')).toEqual({commands: ['/jobs'], queryParams: {project_id: 'none', origin: 'all'}});
    const view = frameListView(listRead('none', {more: {count: 3, by_state: {paused: 3}}}), 'none', t, 'en');
    expect(view.rows.map((r) => r.title)).toEqual(['Scratch notes', 'Morning brief']);
    expect(view.jobs.queryParams).toEqual({project_id: 'none', origin: 'all'});
  });

  it("is empty when the read holds no such frame (a project not visible, or nothing in it)", () => {
    const view = frameListView({...READ, centuries: []}, PLATFORM, t, 'en');
    expect(view.rows).toEqual([]);
    expect(view.moreText).toBeNull();
  });

  it("carries a unit's notes in its line", () => {
    const ops = '22222222-2222-4222-8222-000000000003';
    const row = frameListView(listRead(ops), ops, t, 'en').rows.find(
      (r) => r.id === 'u:automation:00000004-0000-4000-8000-000000000004',
    )!;
    expect(row.line).toBe('Automation · model not known · waits for an event, Refused: the expert no longer exists');
  });
});

describe('frameScrollTop', () => {
  it.each([
    // scrollTop, scroller top, frame top, margin → new scrollTop
    [0, 56, 856, 16, 784],
    [300, 56, 120, 16, 348],
    [300, 56, -200, 16, 28],
    [10, 56, 40, 16, 0],
  ])('from %i with the scroller at %i and the frame at %i (margin %i) scrolls to %i', (scrollTop, top, frame, margin, expected) => {
    expect(frameScrollTop(scrollTop, top, frame, margin)).toBe(expected);
  });
});
