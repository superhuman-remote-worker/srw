/**
 * The legion read, `GET /api/me/legion` (legion_view_on_the_new_chat_landing.md
 * § Data). One read returns everything the legion draws: per project a frame
 * ("century") with its officer and its units, each unit in one of four wire
 * states, plus the colour of every model a drawn unit runs on.
 *
 * These types follow the wire as the server builds it (`services/legion.py`,
 * pinned by `tests/test_legion_wire.py` against the committed fixture
 * `fixtures/legion.json`, which the Cockpit and the CLI read too). Codes such
 * as `detail` only grow: a client shows the wire state's word for a code it
 * does not know, so they are typed as strings.
 */
import type {ModelColor} from '../util/model-color';

/** The four wire states. The legion draws a ring for `working` and `waiting`. */
export type LegionState = 'working' | 'waiting' | 'standing_by' | 'paused';

/** The states in the server's order (`more.by_state`, units within a frame). */
export const LEGION_STATES: readonly LegionState[] = ['waiting', 'working', 'standing_by', 'paused'];

/** A unit's workspace, from the server's lifecycle views; null when none applies. */
export type LegionWorkspace =
  | 'asleep' | 'waking' | 'releasing' | 'held' | 'volume_missing' | 'volume_replaced';

export type LegionUnitKind = 'job' | 'automation' | 'session';

interface LegionUnitBase {
  kind: LegionUnitKind;
  id: string;
  /** The first non-empty line, or null (a session with no title). */
  title: string | null;
  state: LegionState;
  /** A code (`legion.detail.<kind>.<code>` in the locale files). */
  detail: string;
  /** A catalogue id, a key of `LegionRead.models`; null when not known. */
  model: string | null;
  /** UTC ISO 8601; what it means depends on `detail` (§ Data). */
  since: string | null;
}

export interface LegionJobUnit extends LegionUnitBase {
  kind: 'job';
  workspace: LegionWorkspace | null;
}

export interface LegionAutomationUnit extends LegionUnitBase {
  kind: 'automation';
  next_run_at: string | null;
  /** The last refusal text, shown under the words; null after a successful fire. */
  last_status: string | null;
  /** The live run's job id, while one runs. */
  job_id: string | null;
  /** The live run's workspace; always null at rest. */
  workspace: LegionWorkspace | null;
}

export interface LegionSessionUnit extends LegionUnitBase {
  kind: 'session';
  workspace: LegionWorkspace | null;
}

export type LegionUnit = LegionJobUnit | LegionAutomationUnit | LegionSessionUnit;

/** A named officer or a legacy session in the frame's officer row. */
export interface LegionOfficer {
  worker_id?: string;
  name?: string;
  thread_id: string | null;
  state: LegionState;
  detail: string;
  model: string | null;
  since: string | null;
  next_wake_at: string | null;
  /** The caller may open the officer's session (its commissioner, or an admin). */
  can_open_session: boolean;
}

/** The units a frame does not draw: their count and how many per state. */
export interface LegionMore {
  count: number;
  by_state: Partial<Record<LegionState, number>>;
}

/** One frame. "No project" has `project_id` and `project_name` null. */
export interface LegionCentury {
  project_id: string | null;
  project_name: string | null;
  /** Set only for another user's personal project: its owner's display name. */
  owner_name: string | null;
  officer: LegionOfficer | null;
  officers?: LegionOfficer[];
  units: LegionUnit[];
  more: LegionMore;
}

/** Older servers only send the commissioned post. During transition both can exist. */
export function frameOfficers(century: LegionCentury): LegionOfficer[] {
  const named = century.officers ?? [];
  return century.officer ? [century.officer, ...named] : named;
}

export interface LegionTotals {
  /** Units of every frame, drawn or not, officers left out. */
  units: number;
  officers: number;
  working: number;
  waiting: number;
  standing_by: number;
  paused: number;
}

/** A model a drawn unit or officer runs on. A catalogue miss has its id as
 * `label`, `maker: null` and `in_catalog: false`. */
export interface LegionModel {
  label: string;
  maker: string | null;
  color: ModelColor;
  /** False when the catalogue no longer knows the id (deleted, or renamed). */
  in_catalog: boolean;
}

export interface LegionRead {
  generated_at: string;
  /** The visibility in effect: `all` on an admin's "All data", else `mine`. */
  view: 'all' | 'mine';
  totals: LegionTotals;
  /** Frames in all, including those `frames` cut. */
  projects_total: number;
  /** Keyed by catalogue id; a unit whose model is null has no entry. */
  models: Record<string, LegionModel>;
  /** In selection order: frames with action first. */
  centuries: LegionCentury[];
}

/** The key the Cockpit addresses a frame by: its project id, or `none`. */
export function centuryKey(century: Pick<LegionCentury, 'project_id'>): string {
  return century.project_id ?? 'none';
}

/** Whether a state draws a ring: work is open on the unit. */
export function isRinged(state: string): boolean {
  return state === 'working' || state === 'waiting';
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

/**
 * Whether a parsed body has the legion's shape. A body that is JSON but not
 * the read (a proxy's error page, another route's answer) counts as a failed
 * read, never as an empty legion.
 */
export function isLegionRead(body: unknown): body is LegionRead {
  if (!isRecord(body)) return false;
  if (typeof body['generated_at'] !== 'string') return false;
  if (!isRecord(body['totals']) || !isRecord(body['models'])) return false;
  if (typeof body['projects_total'] !== 'number') return false;
  const centuries = body['centuries'];
  if (!Array.isArray(centuries)) return false;
  return centuries.every(
    (century) =>
      isRecord(century) &&
      Array.isArray(century['units']) &&
      isRecord(century['more']) &&
      (century['officers'] === undefined ||
        (Array.isArray(century['officers']) && century['officers'].every(isRecord))) &&
      (century['officer'] === null || isRecord(century['officer'])),
  );
}
