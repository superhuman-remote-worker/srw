/**
 * The legion as one composite widget (§ Click, keyboard, touch): its cells,
 * the arrow-key movement of the ARIA grid pattern, and where a click goes.
 * Pure functions; the component holds the focus.
 *
 * Rows are frames in the order they stand (then the ninth frame); a frame's
 * cells are its name link, its officer, its dots and its `+N`. Left and Right
 * move along the cells and on into the next or previous frame; Up and Down
 * move to the previous or next frame, keeping the position; Home and End go to
 * the frame's first or last cell, with Ctrl (or ⌘) to the formation's.
 */
import {
  frameOfficers,
  centuryKey,
  isRinged,
  type LegionCentury,
  type LegionOfficer,
  type LegionRead,
  type LegionUnit,
} from '../../core/models/legion.model';
import type {LegionLayout} from './legion-fold';

export const ALL_PROJECTS_CELL = 'all';

export function nameCell(key: string): string {
  return `n:${key}`;
}

export function officerCell(key: string, officer?: LegionOfficer): string {
  return officer?.worker_id ? `o:${key}:${officer.worker_id}` : `o:${key}`;
}

export function unitCell(unit: Pick<LegionUnit, 'kind' | 'id'>): string {
  return `u:${unit.kind}:${unit.id}`;
}

export function plusCell(key: string): string {
  return `p:${key}`;
}

/** The focusable cells, one row per frame as it stands. */
export function gridRows(layout: LegionLayout): string[][] {
  const rows = layout.frames
    .map((frame) => [
      ...(frame.century.project_id !== null ? [nameCell(frame.key)] : []),
      ...frameOfficers(frame.century).map((officer) => officerCell(frame.key, officer)),
      ...frame.units.map(unitCell),
      ...(frame.plus > 0 ? [plusCell(frame.key)] : []),
    ])
    .filter((row) => row.length > 0);
  if (layout.allProjects) rows.push([ALL_PROJECTS_CELL]);
  return rows;
}

/** The cell an arrow, Home or End key moves to from `from`; null for any other key. */
export function moveInGrid(rows: readonly string[][], from: string, key: string, toEdge = false): string | null {
  let r = rows.findIndex((row) => row.includes(from));
  if (r < 0) return rows[0]?.[0] ?? null;
  let c = rows[r].indexOf(from);
  switch (key) {
    case 'ArrowRight':
      if (c < rows[r].length - 1) c++;
      else if (r < rows.length - 1) [r, c] = [r + 1, 0];
      break;
    case 'ArrowLeft':
      if (c > 0) c--;
      else if (r > 0) [r, c] = [r - 1, rows[r - 1].length - 1];
      break;
    case 'ArrowDown':
      if (r < rows.length - 1) [r, c] = [r + 1, Math.min(c, rows[r + 1].length - 1)];
      break;
    case 'ArrowUp':
      if (r > 0) [r, c] = [r - 1, Math.min(c, rows[r - 1].length - 1)];
      break;
    case 'Home':
      if (toEdge) r = 0;
      c = 0;
      break;
    case 'End':
      if (toEdge) r = rows.length - 1;
      c = rows[r].length - 1;
      break;
    default:
      return null;
  }
  return rows[r][c];
}

/**
 * Where the focus goes when its cell left the formation on a refresh: the
 * next cell of the same frame that is still there, else the previous one,
 * else the formation's first cell (null when nothing is left).
 */
export function replacementCell(previous: readonly string[][], next: readonly string[][], lost: string): string | null {
  const alive = new Set(next.flat());
  const row = previous.find((cells) => cells.includes(lost));
  if (row) {
    const at = row.indexOf(lost);
    for (const cell of [...row.slice(at + 1), ...row.slice(0, at).reverse()]) {
      if (alive.has(cell)) return cell;
    }
  }
  return next[0]?.[0] ?? null;
}

/** A router target: commands and query parameters for `routerLink`. */
export interface LegionTarget {
  commands: string[];
  queryParams: Record<string, string> | null;
}

/** Where a unit's dot opens (§ Click, keyboard, touch). */
export function unitTarget(unit: LegionUnit): LegionTarget {
  switch (unit.kind) {
    case 'session':
      return {commands: ['/sessions', unit.id], queryParams: null};
    case 'job':
      // The Jobs list filtered to that one job, with its panel open.
      return {commands: ['/jobs'], queryParams: {search: unit.id, origin: 'all', job: unit.id}};
    case 'automation':
      return {commands: ['/automations'], queryParams: {automation: unit.id}};
  }
}

/** The officer opens its session for whoever may open it, else its project. */
export function officerTarget(officer: LegionOfficer, century: LegionCentury): LegionTarget {
  if (officer.thread_id && (officer.can_open_session || century.project_id === null)) {
    return {commands: ['/sessions', officer.thread_id], queryParams: null};
  }
  if (!century.project_id) return frameLegionTarget(century);
  return {commands: ['/projects', century.project_id], queryParams: officer.worker_id ? {tab: 'officers'} : null};
}

/** The full view at one frame: `+N`, and a frame tapped on a touch screen. */
export function frameLegionTarget(century: Pick<LegionCentury, 'project_id'>): LegionTarget {
  return {commands: ['/settings/legion'], queryParams: {project: centuryKey(century)}};
}

/** The cells whose unit or officer has a ring, across the whole read. */
export function ringedCells(read: LegionRead): Set<string> {
  const cells = new Set<string>();
  for (const century of read.centuries) {
    for (const officer of frameOfficers(century)) {
      if (isRinged(officer.state)) cells.add(officerCell(centuryKey(century), officer));
    }
    for (const unit of century.units) if (isRinged(unit.state)) cells.add(unitCell(unit));
  }
  return cells;
}
