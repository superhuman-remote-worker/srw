/**
 * The full view's own words and links (legion_view_on_the_new_chat_landing.md
 * § Many units, many projects; § The phone): the counts per frame and in all,
 * a frame's list with its "and N more" link to the Jobs list, the `?project=`
 * parameter, and where the page scrolls to. Pure functions over a `Translate`,
 * so specs need no TestBed; every key is a literal under a `…Key:` property
 * or in a `t('…')` call, for `i18n-referenced-keys.spec.ts`.
 */
import {
  frameOfficers,
  centuryKey,
  isRinged,
  LEGION_STATES,
  type LegionCentury,
  type LegionRead,
  type LegionState,
} from '../../core/models/legion.model';
import {uuidParam} from '../../core/util/uuid-param';
import {type LegionTarget, officerCell, officerTarget, unitCell, unitTarget} from './legion-grid';
import {cardMeta, type LegionCard, modelPaint, officerCard, type Translate, unitCard} from './legion-words';

/** A frame's list reads up to 200 units, the read's ceiling (§ Data). */
export const FRAME_LIST_DOTS = 200;

/** Space kept above a frame the page scrolls to. */
export const FRAME_SCROLL_MARGIN_PX = 16;

/**
 * The frame a `/settings/legion?project=` link names: a project id (lower case) or
 * `none` for "No project". Anything else is ignored, so a crafted value
 * never reaches the read's query.
 */
export function legionProjectParam(raw: string | null | undefined): string | null {
  if (raw?.trim().toLowerCase() === 'none') return 'none';
  return uuidParam(raw);
}

interface CountWords {
  oneKey: string;
  manyKey: string;
}

const UNIT_WORDS: CountWords = {oneKey: 'legion.counts.unitOne', manyKey: 'legion.counts.units'};
const PROJECT_WORDS: CountWords = {oneKey: 'legion.counts.projectOne', manyKey: 'legion.counts.projects'};
const OFFICER_WORDS: CountWords = {oneKey: 'legion.counts.officerOne', manyKey: 'legion.counts.officers'};

/** The states' count words, in the wire's order (waiting first). */
const STATE_COUNT_WORDS: readonly (CountWords & {state: LegionState})[] = [
  {state: 'waiting', oneKey: 'legion.counts.waitingOne', manyKey: 'legion.counts.waiting'},
  {state: 'working', oneKey: 'legion.counts.workingOne', manyKey: 'legion.counts.working'},
  {state: 'standing_by', oneKey: 'legion.counts.standing_byOne', manyKey: 'legion.counts.standing_by'},
  {state: 'paused', oneKey: 'legion.counts.pausedOne', manyKey: 'legion.counts.paused'},
];

function counted(n: number, words: CountWords, t: Translate, locale: string): string {
  return t(n === 1 ? words.oneKey : words.manyKey, {n: n.toLocaleString(locale)});
}

function stateParts(byState: Readonly<Record<LegionState, number>>, t: Translate, locale: string): string[] {
  return STATE_COUNT_WORDS.filter((w) => byState[w.state] > 0).map((w) => counted(byState[w.state], w, t, locale));
}

/** A frame's units per state: the drawn ones plus those `more` holds back. */
export function frameStateCounts(century: LegionCentury): Record<LegionState, number> {
  const counts = Object.fromEntries(LEGION_STATES.map((state) => [state, 0])) as Record<LegionState, number>;
  for (const unit of century.units) {
    if (unit.state in counts) counts[unit.state]++;
  }
  for (const state of LEGION_STATES) counts[state] += century.more.by_state[state] ?? 0;
  return counts;
}

/** What a frame's foot says on the full view. */
export interface FrameCounts {
  /** "14 units" */
  units: string;
  /** "1 waiting for you · 2 working · 10 standing by", the states above zero; '' when none. */
  states: string;
}

/** A frame's counts: its units (drawn and held back) and how many per state. */
export function frameCounts(century: LegionCentury, t: Translate, locale: string): FrameCounts {
  return {
    units: counted(century.units.length + century.more.count, UNIT_WORDS, t, locale),
    states: stateParts(frameStateCounts(century), t, locale).join(' · '),
  };
}

/** The full view's totals line: projects, units, the states above zero, officers. */
export function legionTotals(read: LegionRead, t: Translate, locale: string): string {
  const totals = read.totals;
  const parts = [
    counted(read.projects_total, PROJECT_WORDS, t, locale),
    counted(totals.units, UNIT_WORDS, t, locale),
    ...stateParts(totals, t, locale),
  ];
  if (totals.officers > 0) parts.push(counted(totals.officers, OFFICER_WORDS, t, locale));
  return parts.join(' · ');
}

/** The Jobs list for a frame's project (`project_id=none` for "No project"), every origin. */
export function frameJobsTarget(key: string): LegionTarget {
  return {commands: ['/jobs'], queryParams: {project_id: key, origin: 'all'}};
}

/** One row of a frame's list: a 44 px target that opens the unit. */
export interface LegionListRow {
  /** The grid's cell id for the same unit, unique in the list. */
  id: string;
  title: string;
  /** "Job · DeepSeek V4.1 Flash · working, started 22 min ago" (an officer: its model and words). */
  line: string;
  paint: string;
  ringed: boolean;
  target: LegionTarget;
}

/** A frame's list, from its own read. */
export interface LegionListView {
  /** The officer first, then every unit in the server's order. */
  rows: LegionListRow[];
  /** "and 1,031 more: open the Jobs list" when the frame holds more than the list; else null. */
  moreText: string | null;
  jobs: LegionTarget;
}

/**
 * A frame's list from its own read (`project=<key>&dots=200`). No such frame
 * in the read (the project is gone, or nothing stands in it now) gives an
 * empty list.
 */
export function frameListView(read: LegionRead, key: string, t: Translate, locale: string): LegionListView {
  const century = read.centuries.find((c) => centuryKey(c) === key);
  const rows: LegionListRow[] = [];
  if (!century) return {rows, moreText: null, jobs: frameJobsTarget(key)};
  // The card's lines as one: kind and model, then the state in words.
  const line = (card: LegionCard) => `${cardMeta(card, t)} · ${[card.words, ...card.notes].join(', ')}`;
  for (const officer of frameOfficers(century)) {
    const card = officerCard(officer, century, read, t, locale);
    rows.push({
      id: officerCell(key, officer),
      title: card.title,
      line: line(card),
      paint: modelPaint(officer.model, read),
      ringed: isRinged(officer.state),
      target: officerTarget(officer, century),
    });
  }
  for (const unit of century.units) {
    const card = unitCard(unit, read, t, locale);
    rows.push({
      id: unitCell(unit),
      title: card.title,
      line: line(card),
      paint: modelPaint(unit.model, read),
      ringed: isRinged(unit.state),
      target: unitTarget(unit),
    });
  }
  const more = century.more.count;
  return {
    rows,
    moreText: more > 0 ? t('legion.list.more', {count: more.toLocaleString(locale)}) : null,
    jobs: frameJobsTarget(key),
  };
}

/**
 * The scroller's `scrollTop` that brings an element's top edge to
 * `marginPx` below the scroller's top edge (both measured on screen), so a
 * page scrolls inside its own scroller, never the document.
 */
export function frameScrollTop(scrollTop: number, scrollerTop: number, elementTop: number, marginPx: number): number {
  return Math.max(0, Math.round(scrollTop + elementTop - scrollerTop - marginPx));
}
