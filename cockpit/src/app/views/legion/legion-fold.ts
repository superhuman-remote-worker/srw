/**
 * The legion's layout as pure functions (legion_view_on_the_new_chat_landing.md
 * § The fold, § The phone, § The formation): which frames stand where, how
 * many dots each draws, and what gives way when the room is short.
 *
 * The sizes are board J's, measured in the Cockpit's font (research report
 * seams_8, E28): a frame is 2 px of border, 10 + 12 px of padding and an
 * 18 px name line (42 px), plus 6 + 24 px for the officer's row and 6 px and
 * then 24 px for each row of five dots. With an officer that is 102 / 126 /
 * 150 px for one, two or three dot rows; without, 72 / 96 / 120 px. Frames
 * stand 12 px apart. The component's stylesheet draws these same numbers.
 */
import {frameOfficers, centuryKey, type LegionCentury, type LegionUnit} from '../../core/models/legion.model';

export const FRAME_WIDTH_PX = 148;
/** The narrowest phone frame: five dot slots, 2 × 9 px padding, the border. */
export const PHONE_FRAME_MIN_PX = 140;
export const FIELD_GAP_PX = 12;
export const DOT_PITCH_PX = 24;
export const DOTS_PER_ROW = 5;
/** Border, padding and the name line. */
export const FRAME_CHROME_PX = 42;
/** The gap and the officer's own row. */
export const OFFICER_ROW_PX = 30;
/** The gap above the dot rows. */
export const DOTS_GAP_PX = 6;
/** The ninth frame ("All projects") alone in a row. */
export const NINTH_FRAME_MIN_PX = 68;
/** The empty legion's line (two lines of text). */
export const EMPTY_LINE_PX = 44;
/**
 * Frames in a row on the landing's desktop, and rows of frames there. The
 * full view takes as many frames in a row as its width holds (owner,
 * 2026-12-08).
 */
export const MAX_COLUMNS = 3;
export const MAX_FRAME_ROWS = 3;
/** The landing's places: a three-by-three field (D11). */
export const LANDING_PLACES = 9;
/** The landing draws at most two dot rows per frame (nine dots and `+N`). */
export const LANDING_DOT_ROWS = 2;

export type LegionMode = 'landing' | 'full';

export interface FramesPerRow {
  columns: number;
  frameWidthPx: number;
}

/**
 * How many frames stand side by side in a content box `widthPx` wide.
 * Desktop: 148 px frames, as many as fit, at most `maxColumns` (the
 * landing's three; the full view passes no cap). Phone: two fluid frames of
 * (width − 12) / 2 while each keeps 140 px, else one per row. A width of 0 or
 * less (not measured yet) draws three, as wide enough for the landing.
 */
export function framesPerRow(
  widthPx: number,
  phone: boolean,
  maxColumns: number = MAX_COLUMNS,
): FramesPerRow {
  const width = widthPx > 0 ? widthPx : Number.POSITIVE_INFINITY;
  if (phone) {
    if (width >= 2 * PHONE_FRAME_MIN_PX + FIELD_GAP_PX) {
      const fluid = Number.isFinite(width) ? Math.floor((width - FIELD_GAP_PX) / 2) : FRAME_WIDTH_PX;
      return {columns: 2, frameWidthPx: fluid};
    }
    return {columns: 1, frameWidthPx: Math.max(PHONE_FRAME_MIN_PX, Math.min(FRAME_WIDTH_PX, width))};
  }
  if (!Number.isFinite(width)) return {columns: MAX_COLUMNS, frameWidthPx: FRAME_WIDTH_PX};
  const fit = Math.floor((width + FIELD_GAP_PX) / (FRAME_WIDTH_PX + FIELD_GAP_PX));
  return {columns: Math.max(1, Math.min(maxColumns, fit)), frameWidthPx: FRAME_WIDTH_PX};
}

/** One placed frame. */
export interface LegionFrameView {
  /** The project id, or `none` for "No project". */
  key: string;
  century: LegionCentury;
  /** The units drawn, in the server's order (ringed first). */
  units: readonly LegionUnit[];
  /** The `+N` count; 0 draws no `+N`. */
  plus: number;
  dotRows: number;
  heightPx: number;
  /** The frame's column in the field, from 0 (0 for a wide frame). */
  column: number;
  /**
   * The frame stands across the whole field, in a row of its own: the full
   * view's frame with its list open. Never on the landing.
   */
  wide: boolean;
}

export interface LegionLayout {
  /** False when the legion folded away (step 4 of the fold). */
  visible: boolean;
  /** The read has no frame at all: the empty line. */
  empty: boolean;
  columns: number;
  frameWidthPx: number;
  /** Dot rows a frame may draw at most: 2 or 1 on the landing, unbounded on the full view. */
  dotRowCap: number;
  frames: LegionFrameView[];
  /** The last place is the frame that opens the full view. */
  allProjects: boolean;
  /** The ninth frame's column, when it stands. */
  allProjectsColumn: number;
  heightPx: number;
}

export interface LegionFoldOptions {
  mode?: LegionMode;
  phone?: boolean;
  /** Frames in all (`projects_total`), including those the server cut. */
  projectsTotal?: number;
  /**
   * The full view only: keys of the frames that stand across the whole field
   * (their list is open). The landing ignores it.
   */
  wide?: ReadonlySet<string>;
}

/** The height of one frame with these rows. */
export function frameHeight(officers: number, dotRows: number): number {
  const officerRows = Math.ceil(officers / DOTS_PER_ROW);
  const officerHeight = officerRows ? OFFICER_ROW_PX + (officerRows - 1) * DOT_PITCH_PX : 0;
  return FRAME_CHROME_PX + officerHeight + (dotRows > 0 ? DOTS_GAP_PX + dotRows * DOT_PITCH_PX : 0);
}

/**
 * What a frame draws under a cap of `dotRowCap` rows: every unit when all
 * fit and the server held none back, else one slot less than the cap and
 * `+N` for the rest. Ringed units come first on the wire, so a short frame
 * keeps the working ones.
 */
export function frameDots(
  century: LegionCentury,
  dotRowCap: number,
): {units: readonly LegionUnit[]; plus: number; dotRows: number} {
  const slots = dotRowCap * DOTS_PER_ROW;
  const total = century.units.length + century.more.count;
  if (century.more.count === 0 && century.units.length <= slots) {
    return {units: century.units, plus: 0, dotRows: Math.ceil(century.units.length / DOTS_PER_ROW)};
  }
  const shown = Math.min(century.units.length, slots - 1);
  const plus = total - shown;
  const used = shown + (plus > 0 ? 1 : 0);
  return {units: century.units.slice(0, shown), plus, dotRows: Math.ceil(used / DOTS_PER_ROW)};
}

/**
 * The stable placement: the frames kept (the first k of the selection order)
 * sorted by project name, case folded, "No project" last.
 */
export function placeCenturies(kept: readonly LegionCentury[]): LegionCentury[] {
  return [...kept].sort((a, b) => {
    if (a.project_id === null || b.project_id === null) {
      if (a.project_id === b.project_id) return 0;
      return a.project_id === null ? 1 : -1;
    }
    const byName = (a.project_name ?? '').localeCompare(b.project_name ?? '', undefined, {sensitivity: 'base'});
    return byName !== 0 ? byName : centuryKey(a).localeCompare(centuryKey(b));
  });
}

function arrange(
  kept: readonly LegionCentury[],
  allProjects: boolean,
  dotRowCap: number,
  grid: FramesPerRow,
  wide: ReadonlySet<string> = new Set(),
): LegionLayout {
  // Frames flow into rows of `grid.columns`; a wide frame closes the row
  // before it and stands alone in its own, as the field's CSS grid places it.
  const rows: number[][] = [];
  let row: number[] = [];
  const place = (heightPx: number, alone = false): number => {
    if (alone && row.length > 0) {
      rows.push(row);
      row = [];
    }
    const column = row.length;
    row.push(heightPx);
    if (alone || row.length === grid.columns) {
      rows.push(row);
      row = [];
    }
    return column;
  };
  const frames: LegionFrameView[] = placeCenturies(kept).map((century) => {
    const key = centuryKey(century);
    const dots = frameDots(century, dotRowCap);
    const heightPx = frameHeight(frameOfficers(century).length, dots.dotRows);
    const isWide = wide.has(key);
    return {key, century, ...dots, heightPx, column: place(heightPx, isWide), wide: isWide};
  });
  const allProjectsColumn = allProjects ? place(NINTH_FRAME_MIN_PX) : 0;
  if (row.length > 0) rows.push(row);
  let heightPx = 0;
  rows.forEach((heights, i) => {
    heightPx += Math.max(...heights) + (i > 0 ? FIELD_GAP_PX : 0);
  });
  return {
    visible: true,
    empty: false,
    columns: grid.columns,
    frameWidthPx: grid.frameWidthPx,
    dotRowCap,
    frames,
    allProjects,
    allProjectsColumn,
    heightPx,
  };
}

/**
 * Where a dot's card is anchored: at the dot's left edge in the first
 * column, at its right edge in the last, centred between, so the card stays
 * over the field. A wide frame draws its dots in the middle of the field:
 * centred, unless the field is a single column.
 */
export function cardAnchor(
  frame: Pick<LegionFrameView, 'column' | 'wide'>,
  columns: number,
): 'start' | 'middle' | 'end' {
  if (frame.wide) return columns > 1 ? 'middle' : 'start';
  if (frame.column === 0) return 'start';
  return frame.column === columns - 1 ? 'end' : 'middle';
}

/**
 * Lay the legion out in a room `roomPx` high (Infinity when not measured)
 * and a content box `widthPx` wide.
 *
 * The full view draws every frame and every unit the read sent. The landing
 * has at most nine places (three rows of frames); with more frames than
 * places the last place is the ninth frame, "All projects". It gives way in
 * this order until the field fits: (1) at most two dot rows per frame, (2) one
 * dot row, (3) fewer rows of frames, folded into the ninth frame, keeping the
 * front of the selection order, (4) hidden.
 */
export function foldLegion(
  roomPx: number,
  widthPx: number,
  centuries: readonly LegionCentury[],
  options: LegionFoldOptions = {},
): LegionLayout {
  const grid = framesPerRow(
    widthPx,
    options.phone ?? false,
    options.mode === 'full' ? Number.POSITIVE_INFINITY : MAX_COLUMNS,
  );
  if (centuries.length === 0) {
    return {
      visible: roomPx >= EMPTY_LINE_PX,
      empty: true,
      columns: grid.columns,
      frameWidthPx: grid.frameWidthPx,
      dotRowCap: 0,
      frames: [],
      allProjects: false,
      allProjectsColumn: 0,
      heightPx: EMPTY_LINE_PX,
    };
  }
  if (options.mode === 'full') {
    // A wide frame's list is not measured: `heightPx` counts its dots only.
    return arrange(centuries, false, Number.POSITIVE_INFINITY, grid, options.wide);
  }

  const total = Math.max(options.projectsTotal ?? 0, centuries.length);
  const maxPlaces = Math.min(LANDING_PLACES, grid.columns * MAX_FRAME_ROWS);
  const fullRows = Math.ceil(Math.min(total, maxPlaces) / grid.columns);
  const tries: Array<[rows: number, dotRowCap: number]> = [
    [fullRows, LANDING_DOT_ROWS],
    [fullRows, 1],
  ];
  for (let rows = fullRows - 1; rows >= 1; rows--) tries.push([rows, 1]);

  for (const [rows, dotRowCap] of tries) {
    const places = Math.min(maxPlaces, grid.columns * rows);
    const allProjects = total > places;
    const kept = centuries.slice(0, allProjects ? places - 1 : places);
    const layout = arrange(kept, allProjects, dotRowCap, grid);
    if (layout.heightPx <= roomPx) return layout;
  }
  return {
    visible: false,
    empty: false,
    columns: grid.columns,
    frameWidthPx: grid.frameWidthPx,
    dotRowCap: 1,
    frames: [],
    allProjects: false,
    allProjectsColumn: 0,
    heightPx: 0,
  };
}
