import {describe, expect, it} from 'vitest';
import fixture from '../../core/models/fixtures/legion.json';
import type {LegionCentury, LegionRead, LegionUnit} from '../../core/models/legion.model';
import {
  FIELD_GAP_PX,
  NINTH_FRAME_MIN_PX,
  cardAnchor,
  foldLegion,
  frameDots,
  frameHeight,
  framesPerRow,
  placeCenturies,
} from './legion-fold';

const READ = fixture as unknown as LegionRead;

function unit(i: number, state: LegionUnit['state'] = 'standing_by'): LegionUnit {
  return {
    kind: 'job', id: `u-${i}`, title: `Unit ${i}`, state, detail: 'queued',
    model: null, since: null, workspace: null,
  };
}

/** A frame that is full on every fold step: an officer, nine units sent, more held back. */
function fullFrame(name: string | null, id = name): LegionCentury {
  return {
    project_id: id === null ? null : `p-${id}`,
    project_name: name,
    owner_name: null,
    officer: {
      thread_id: `t-${id}`, state: 'standing_by', detail: 'asleep', model: null,
      since: null, next_wake_at: null, can_open_session: true,
    },
    units: Array.from({length: 9}, (_, i) => unit(i, i < 2 ? 'working' : 'standing_by')),
    more: {count: 5, by_state: {standing_by: 5}},
  };
}

function frames(count: number): LegionCentury[] {
  return Array.from({length: count}, (_, i) => fullFrame(`Project ${String(i + 1).padStart(2, '0')}`));
}

describe('framesPerRow', () => {
  it.each([
    // The measured desktop content box (604), board J's three-frame width (468),
    // and the narrow windows of seams_8 E33 (428 at 800 px wide with the rail).
    [604, 3, 148],
    [473, 3, 148],
    [468, 3, 148],
    [467, 2, 148],
    [428, 2, 148],
    [308, 2, 148],
    [307, 1, 148],
    [0, 3, 148],
  ])('desktop: a %i px box holds %i frames of %i px', (width, columns, frameWidth) => {
    expect(framesPerRow(width, false)).toEqual({columns, frameWidthPx: frameWidth});
  });

  it.each([
    // The full view at 1440 px (a 1,132 px content box) and at 1280 px with
    // the rail (972 px): as many frames as fit (owner, 2026-12-08).
    [1132, 7],
    [972, 6],
    [468, 3],
    [467, 2],
    [0, 3],
  ])('desktop without a cap: a %i px box holds %i frames', (width, columns) => {
    expect(framesPerRow(width, false, Number.POSITIVE_INFINITY)).toEqual({columns, frameWidthPx: 148});
  });

  it.each([
    // The measured phone content boxes (seams_8 E32): 390, 375 and 360 px phones.
    [331, 2, 159],
    [317, 2, 152],
    [304, 2, 146],
    // The fluid frame keeps 140 px: two still fit at 292, not below.
    [292, 2, 140],
    [291, 1, 148],
    // A 320 px phone.
    [268, 1, 148],
  ])('phone: a %i px box holds %i frames of %i px', (width, columns, frameWidth) => {
    expect(framesPerRow(width, true)).toEqual({columns, frameWidthPx: frameWidth});
  });
});

describe('frameHeight', () => {
  it.each([
    [1, 1, 102],
    [5, 1, 102],
    [6, 1, 126],
    [11, 0, 120],
    [1, 2, 126],
    [1, 3, 150],
    [0, 1, 72],
    [0, 2, 96],
    [0, 3, 120],
  ])('officer %s with %i dot rows is %i px (seams_8 E28)', (officer, rows, px) => {
    expect(frameHeight(officer, rows)).toBe(px);
  });
});

describe('frameDots', () => {
  it('draws every unit when they fit and none was held back', () => {
    const century: LegionCentury = {...fullFrame('A'), units: [unit(1), unit(2), unit(3)], more: {count: 0, by_state: {}}};
    expect(frameDots(century, 2)).toEqual({units: century.units, plus: 0, dotRows: 1});
  });

  it('draws nine dots and +N on two rows, four and +N on one', () => {
    const century = fullFrame('A');
    const two = frameDots(century, 2);
    expect(two.units.map((u) => u.id)).toEqual(century.units.map((u) => u.id));
    expect(two.plus).toBe(5);
    expect(two.dotRows).toBe(2);

    const one = frameDots(century, 1);
    expect(one.units.map((u) => u.id)).toEqual(['u-0', 'u-1', 'u-2', 'u-3']);
    expect(one.plus).toBe(10);
    expect(one.dotRows).toBe(1);
  });

  it('cannot draw a unit the server held back, even when a slot is free', () => {
    const century: LegionCentury = {...fullFrame('A'), more: {count: 1, by_state: {paused: 1}}};
    expect(frameDots(century, 2)).toMatchObject({plus: 1, dotRows: 2});
    expect(frameDots(century, 2).units).toHaveLength(9);
  });

  it('draws everything sent on the full view, with the rest as +N', () => {
    const century: LegionCentury = {
      ...fullFrame('A'),
      units: Array.from({length: 13}, (_, i) => unit(i)),
      more: {count: 1187, by_state: {standing_by: 1187}},
    };
    expect(frameDots(century, Number.POSITIVE_INFINITY)).toMatchObject({plus: 1187, dotRows: 3});
  });
});

describe('placeCenturies', () => {
  it('sorts by name, case folded, with "No project" last', () => {
    const placed = placeCenturies([fullFrame('zeta'), fullFrame(null), fullFrame('Alpha'), fullFrame('beta')]);
    expect(placed.map((c) => c.project_name)).toEqual(['Alpha', 'beta', 'zeta', null]);
  });
});

describe('foldLegion on the landing (desktop, 604 px, twelve projects)', () => {
  const twelve = frames(12).slice(0, 8);

  it.each([
    // Room in px at 1280×800 as built, then with board J's geometry at
    // 1280×800, 1440×900 and 1920×1080 (seams_8 E29, E31).
    {room: 325, frameRows: 2, dotRowCap: 1, drawn: 5, height: 2 * 102 + FIELD_GAP_PX},
    {room: 394, frameRows: 3, dotRowCap: 1, drawn: 8, height: 3 * 102 + 2 * FIELD_GAP_PX},
    {room: 487, frameRows: 3, dotRowCap: 2, drawn: 8, height: 3 * 126 + 2 * FIELD_GAP_PX},
    {room: 655, frameRows: 3, dotRowCap: 2, drawn: 8, height: 3 * 126 + 2 * FIELD_GAP_PX},
  ])('a $room px room keeps $frameRows rows of frames at $dotRowCap dot rows', ({room, dotRowCap, drawn, height}) => {
    const layout = foldLegion(room, 604, twelve, {projectsTotal: 12});
    expect(layout.visible).toBe(true);
    expect(layout.columns).toBe(3);
    expect(layout.dotRowCap).toBe(dotRowCap);
    expect(layout.frames).toHaveLength(drawn);
    expect(layout.allProjects).toBe(true);
    expect(layout.heightPx).toBe(height);
    expect(layout.heightPx).toBeLessThanOrEqual(room);
  });

  it('keeps the front of the selection order when rows fold, placed by name', () => {
    const order = ['Zulu', 'Echo', 'Alpha', 'Kilo', 'Bravo', 'Mike', 'Delta', 'Golf'].map((n) => fullFrame(n));
    const layout = foldLegion(325, 604, order, {projectsTotal: 12});
    // Five places and the ninth: the first five of the wire, sorted.
    expect(layout.frames.map((f) => f.century.project_name)).toEqual(['Alpha', 'Bravo', 'Echo', 'Kilo', 'Zulu']);
    expect(layout.frames.map((f) => f.column)).toEqual([0, 1, 2, 0, 1]);
    expect(layout.allProjectsColumn).toBe(2);
  });

  it('draws nine projects whole, with no ninth frame', () => {
    const layout = foldLegion(Number.POSITIVE_INFINITY, 604, frames(9), {projectsTotal: 9});
    expect(layout.frames).toHaveLength(9);
    expect(layout.allProjects).toBe(false);
  });

  it('turns the ninth place into "All projects" from ten projects', () => {
    const layout = foldLegion(Number.POSITIVE_INFINITY, 604, frames(8), {projectsTotal: 10});
    expect(layout.frames).toHaveLength(8);
    expect(layout.allProjects).toBe(true);
  });

  it('uses fewer rows for fewer projects', () => {
    const layout = foldLegion(Number.POSITIVE_INFINITY, 604, frames(4), {projectsTotal: 4});
    expect(layout.frames).toHaveLength(4);
    expect(layout.heightPx).toBe(2 * 126 + FIELD_GAP_PX);
  });

  it('hides the legion when not even one row of frames fits', () => {
    const layout = foldLegion(101, 604, frames(4), {projectsTotal: 4});
    expect(layout.visible).toBe(false);
    expect(layout.frames).toEqual([]);
  });

  it('lays out the wire fixture: six frames placed by name, "No project" last', () => {
    const layout = foldLegion(Number.POSITIVE_INFINITY, 604, READ.centuries, {projectsTotal: READ.projects_total});
    expect(layout.frames.map((f) => f.key)).toEqual([
      '22222222-2222-4222-8222-000000000005', // Ada's Project
      '22222222-2222-4222-8222-000000000004', // Bob's Project
      '22222222-2222-4222-8222-000000000003', // Ops
      '22222222-2222-4222-8222-000000000001', // Platform
      '22222222-2222-4222-8222-000000000002', // Research
      'none',
    ]);
    const platform = layout.frames[3];
    expect(platform.units).toHaveLength(9);
    expect(platform.plus).toBe(9);
    expect(layout.allProjects).toBe(false);
    expect(layout.heightPx).toBe(126 + FIELD_GAP_PX + 126);
  });
});

describe('foldLegion on a phone', () => {
  it.each([
    // Board J's geometry (seams_8 E31): 390×844, 390×664, 375×667, 393×727.
    {room: 428, width: 331, rows: 3, dotRowCap: 2, drawn: 5},
    {room: 264, width: 331, rows: 2, dotRowCap: 1, drawn: 3},
    {room: 266, width: 317, rows: 2, dotRowCap: 1, drawn: 3},
    {room: 321, width: 333, rows: 2, dotRowCap: 1, drawn: 3},
  ])('a $width px box with $room px of room is two by $rows', ({room, width, rows, dotRowCap, drawn}) => {
    const layout = foldLegion(room, width, frames(8), {phone: true, projectsTotal: 12});
    expect(layout.columns).toBe(2);
    expect(layout.dotRowCap).toBe(dotRowCap);
    expect(layout.frames).toHaveLength(drawn);
    expect(layout.allProjects).toBe(true);
    expect(Math.ceil((layout.frames.length + 1) / 2)).toBe(rows);
  });

  it('stacks frames one per row in a 268 px box', () => {
    const layout = foldLegion(Number.POSITIVE_INFINITY, 268, frames(4), {phone: true, projectsTotal: 4});
    expect(layout.columns).toBe(1);
    expect(layout.frames).toHaveLength(2);
    expect(layout.allProjects).toBe(true);
  });

  it('folds every frame into the ninth before it hides', () => {
    const layout = foldLegion(NINTH_FRAME_MIN_PX, 268, frames(4), {phone: true, projectsTotal: 4});
    expect(layout.visible).toBe(true);
    expect(layout.frames).toEqual([]);
    expect(layout.allProjects).toBe(true);
    expect(foldLegion(NINTH_FRAME_MIN_PX - 1, 268, frames(4), {phone: true, projectsTotal: 4}).visible).toBe(false);
  });
});

describe('foldLegion on the full view', () => {
  it('draws every frame and every unit sent, with no ninth frame and no room limit', () => {
    const layout = foldLegion(0, 604, frames(14), {mode: 'full', projectsTotal: 14});
    expect(layout.visible).toBe(true);
    expect(layout.frames).toHaveLength(14);
    expect(layout.allProjects).toBe(false);
    expect(layout.frames[0].units).toHaveLength(9);
    expect(layout.frames[0].plus).toBe(5);
  });

  it('takes as many frames in a row as its width holds; the landing keeps three', () => {
    expect(foldLegion(0, 1132, frames(14), {mode: 'full'}).columns).toBe(7);
    expect(foldLegion(400, 1132, frames(14)).columns).toBe(3);
  });

  it('stands a frame with its list open across the field, in a row of its own', () => {
    // Projects 01–07 by name; 02 is open: 01 alone, 02 wide, then 03 04 05, 06 07.
    const layout = foldLegion(Number.POSITIVE_INFINITY, 604, frames(7), {mode: 'full', wide: new Set(['p-Project 02'])});
    expect(layout.frames.map((f) => [f.key.slice(-2), f.column, f.wide])).toEqual([
      ['01', 0, false],
      ['02', 0, true],
      ['03', 0, false],
      ['04', 1, false],
      ['05', 2, false],
      ['06', 0, false],
      ['07', 1, false],
    ]);
    // Four rows of frames (nine dots and +5: two dot rows; the wide frame's
    // list is not measured) and three gaps.
    expect(layout.heightPx).toBe(4 * frameHeight(1, 2) + 3 * FIELD_GAP_PX);
  });

  it('ignores wide frames on the landing', () => {
    const layout = foldLegion(Number.POSITIVE_INFINITY, 604, frames(4), {wide: new Set(['p-Project 02'])});
    expect(layout.frames.map((f) => [f.column, f.wide])).toEqual([[0, false], [1, false], [2, false], [0, false]]);
  });
});

describe('cardAnchor', () => {
  it.each([
    [{column: 0, wide: false}, 3, 'start'],
    [{column: 1, wide: false}, 3, 'middle'],
    [{column: 2, wide: false}, 3, 'end'],
    [{column: 1, wide: false}, 2, 'end'],
    [{column: 0, wide: false}, 1, 'start'],
    [{column: 0, wide: true}, 3, 'middle'],
    [{column: 0, wide: true}, 2, 'middle'],
    [{column: 0, wide: true}, 1, 'start'],
  ] as const)('anchors %o in %i columns at the %s', (frame, columns, anchor) => {
    expect(cardAnchor(frame, columns)).toBe(anchor);
  });
});

describe('foldLegion with no frame', () => {
  it('shows the empty line when it fits, and hides it otherwise', () => {
    expect(foldLegion(394, 604, [], {projectsTotal: 0})).toMatchObject({visible: true, empty: true, frames: []});
    expect(foldLegion(20, 604, [], {projectsTotal: 0}).visible).toBe(false);
  });
});
