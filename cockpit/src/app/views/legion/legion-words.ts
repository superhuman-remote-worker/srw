/**
 * What the legion says (legion_view_on_the_new_chat_landing.md § The tooltip,
 * the legend, the screen reader; § Data's `detail` table; § Words): the card
 * of a dot, each dot's accessible name, the hidden summary and the legend's
 * model list. Pure functions over a `Translate`, so specs need no TestBed.
 *
 * Every i18n key here is a literal under a `key:` / `…Key:` property or in a
 * `t('…')` call, so `i18n-referenced-keys.spec.ts` checks it exists in both
 * locales. Detail codes only grow: a code this Cockpit does not know shows the
 * wire state's word.
 */
import {
  frameOfficers,
  type LegionCentury,
  type LegionOfficer,
  type LegionRead,
  type LegionUnit,
  type LegionUnitKind,
} from '../../core/models/legion.model';
import {isModelMaker, modelColorVar, modelMakerKey} from '../../core/util/model-color';

export type Translate = (key: string, params?: Record<string, unknown>) => string;

type WordsKind = LegionUnitKind | 'officer';

interface DetailWords {
  kind: WordsKind;
  code: string;
  key: string;
  /** Which time the words name: the age of `since`, or a clock time. */
  time?: 'ago' | 'next_run_at' | 'next_wake_at';
  /** The words when that time is missing. */
  bareKey?: string;
}

/** The card words per kind and `detail` code (§ Data). */
export const DETAIL_WORDS: readonly DetailWords[] = [
  {kind: 'job', code: 'processing', key: 'legion.detail.job.processing', time: 'ago', bareKey: 'legion.detail.job.processingBare'},
  {kind: 'job', code: 'reviewing', key: 'legion.detail.job.reviewing'},
  {kind: 'job', code: 'waiting_subjob', key: 'legion.detail.job.waiting_subjob'},
  {kind: 'job', code: 'pending_review', key: 'legion.detail.job.pending_review'},
  {kind: 'job', code: 'waiting_for_reply', key: 'legion.detail.job.waiting_for_reply'},
  {kind: 'job', code: 'sudo', key: 'legion.detail.job.sudo'},
  {kind: 'job', code: 'queued', key: 'legion.detail.job.queued', time: 'ago', bareKey: 'legion.detail.job.queuedBare'},
  {kind: 'job', code: 'system_pause', key: 'legion.detail.job.system_pause'},
  {kind: 'job', code: 'held', key: 'legion.detail.job.held'},
  {kind: 'job', code: 'archived', key: 'legion.detail.job.archived'},
  {kind: 'job', code: 'workspace_held', key: 'legion.detail.job.workspace_held'},
  {
    kind: 'automation', code: 'scheduled', key: 'legion.detail.automation.scheduled',
    time: 'next_run_at', bareKey: 'legion.detail.automation.scheduledBare',
  },
  {kind: 'automation', code: 'listening', key: 'legion.detail.automation.listening'},
  {kind: 'automation', code: 'event', key: 'legion.detail.automation.event'},
  {kind: 'automation', code: 'on_demand', key: 'legion.detail.automation.on_demand'},
  {kind: 'automation', code: 'off', key: 'legion.detail.automation.off'},
  {kind: 'session', code: 'approval', key: 'legion.detail.session.approval'},
  {kind: 'session', code: 'question', key: 'legion.detail.session.question'},
  {kind: 'session', code: 'sudo_approval', key: 'legion.detail.session.sudo_approval'},
  {kind: 'session', code: 'parked', key: 'legion.detail.session.parked'},
  {kind: 'session', code: 'working', key: 'legion.detail.session.working', time: 'ago', bareKey: 'legion.detail.session.workingBare'},
  {kind: 'session', code: 'queued_input', key: 'legion.detail.session.queued_input'},
  {kind: 'session', code: 'resting', key: 'legion.detail.session.resting', time: 'ago', bareKey: 'legion.detail.session.restingBare'},
  {kind: 'session', code: 'approval_expired', key: 'legion.detail.session.approval_expired'},
  {kind: 'officer', code: 'awake', key: 'legion.detail.officer.awake'},
  {kind: 'officer', code: 'asleep', key: 'legion.detail.officer.asleep', time: 'next_wake_at', bareKey: 'legion.detail.officer.asleepBare'},
  {kind: 'officer', code: 'held', key: 'legion.detail.officer.held'},
];

const STATE_WORDS: readonly {state: string; key: string}[] = [
  {state: 'working', key: 'legion.state.working'},
  {state: 'waiting', key: 'legion.state.waiting'},
  {state: 'standing_by', key: 'legion.state.standing_by'},
  {state: 'paused', key: 'legion.state.paused'},
];

const KIND_WORDS: readonly {kind: LegionUnitKind; key: string; untitledKey: string}[] = [
  {kind: 'job', key: 'legion.kind.job', untitledKey: 'legion.untitled.job'},
  {kind: 'automation', key: 'legion.kind.automation', untitledKey: 'legion.untitled.automation'},
  {kind: 'session', key: 'legion.kind.session', untitledKey: 'legion.untitled.session'},
];

const WORKSPACE_WORDS: readonly {workspace: string; key: string}[] = [
  {workspace: 'asleep', key: 'legion.workspace.asleep'},
  {workspace: 'waking', key: 'legion.workspace.waking'},
  {workspace: 'releasing', key: 'legion.workspace.releasing'},
  {workspace: 'held', key: 'legion.workspace.held'},
  {workspace: 'volume_missing', key: 'legion.workspace.volume_missing'},
  {workspace: 'volume_replaced', key: 'legion.workspace.volume_replaced'},
];

/** The fields the words read; a unit or an officer. */
interface Wordable {
  state: string;
  detail: string;
  since: string | null;
  next_run_at?: string | null;
  next_wake_at?: string | null;
}

/** "just now", "22 min ago", "3 h ago", "2 days ago": from `since` to `now`. */
export function agoPhrase(since: string, now: string, t: Translate): string {
  const minutes = Math.floor((Date.parse(now) - Date.parse(since)) / 60_000);
  if (!Number.isFinite(minutes) || minutes < 1) return t('legion.time.now');
  if (minutes < 60) return t('legion.time.minutes', {n: minutes});
  const hours = Math.floor(minutes / 60);
  if (hours < 24) return t('legion.time.hours', {n: hours});
  const days = Math.floor(hours / 24);
  return t(days === 1 ? 'legion.time.dayOne' : 'legion.time.days', {n: days});
}

/** A clock time in 24 hours: "14:00" today, "Mon 06:00" within the week, else with the date. */
export function clockPhrase(at: string, now: string, locale: string): string {
  const when = new Date(at);
  const today = new Date(now);
  if (Number.isNaN(when.getTime())) return at;
  const time = when.toLocaleTimeString(locale, {hour: '2-digit', minute: '2-digit', hour12: false});
  if (when.toDateString() === today.toDateString()) return time;
  const days = (when.getTime() - today.getTime()) / 86_400_000;
  if (days > 0 && days < 6) return `${when.toLocaleDateString(locale, {weekday: 'short'})} ${time}`;
  return when.toLocaleString(locale, {day: 'numeric', month: 'short', hour: '2-digit', minute: '2-digit', hour12: false});
}

/** The wire state's own word ("working", "waiting for you", …). */
export function stateWords(state: string, t: Translate): string {
  const entry = STATE_WORDS.find((w) => w.state === state) ?? STATE_WORDS[2];
  return t(entry.key);
}

/** The state in words for one unit or officer ("working, started 22 min ago"). */
export function detailWords(kind: WordsKind, item: Wordable, now: string, t: Translate, locale: string): string {
  const entry = DETAIL_WORDS.find((w) => w.kind === kind && w.code === item.detail);
  if (!entry) {
    // An automation running a live job carries the job's code.
    if (kind === 'automation' && DETAIL_WORDS.some((w) => w.kind === 'job' && w.code === item.detail)) {
      return t('legion.detail.automation.running', {words: detailWords('job', item, now, t, locale)});
    }
    return stateWords(item.state, t);
  }
  if (!entry.time) return t(entry.key);
  const value = entry.time === 'ago' ? item.since : (item[entry.time] ?? null);
  if (!value) return t(entry.bareKey ?? entry.key);
  return entry.time === 'ago'
    ? t(entry.key, {ago: agoPhrase(value, now, t)})
    : t(entry.key, {at: clockPhrase(value, now, locale)});
}

/** A model's name: its label, "model not known", or the stale catalogue wording. */
export function modelWords(modelId: string | null, read: LegionRead, t: Translate): string {
  if (modelId === null) return t('legion.model.unknown');
  const entry = read.models[modelId];
  if (!entry) return modelId;
  // The server says when the catalogue no longer knows the id; an older
  // server without the flag is taken at its label.
  if (entry.in_catalog === false) return t('legion.model.stale', {id: modelId});
  return entry.label;
}

/** The CSS colour a model's dot is painted with. */
export function modelPaint(modelId: string | null, read: LegionRead): string {
  const entry = modelId === null ? undefined : read.models[modelId];
  return modelColorVar(entry?.color ?? {custom: null, default: 'none'});
}

/** A frame's name: the project's, or "No project". */
export function frameName(century: LegionCentury, t: Translate): string {
  return century.project_name ?? t('legion.noProject');
}

/** The card at a dot, as lines. */
export interface LegionCard {
  title: string;
  /** "Job" (empty for an officer, whose title names the post). */
  kind: string;
  model: string;
  words: string;
  /** Short extra lines: the workspace, an automation's last refusal. */
  notes: string[];
}

export function unitCard(unit: LegionUnit, read: LegionRead, t: Translate, locale: string): LegionCard {
  const kind = KIND_WORDS.find((k) => k.kind === unit.kind) ?? KIND_WORDS[0];
  const notes: string[] = [];
  const workspace = WORKSPACE_WORDS.find((w) => w.workspace === unit.workspace);
  // A held job's words already say it; the line would repeat them.
  const repeats = unit.detail === 'workspace_held' && unit.workspace === 'held';
  if (workspace && !repeats) notes.push(t(workspace.key));
  if (unit.kind === 'automation' && unit.last_status) notes.push(unit.last_status);
  return {
    title: unit.title ?? t(kind.untitledKey),
    kind: t(kind.key),
    model: modelWords(unit.model, read, t),
    words: detailWords(unit.kind, unit, read.generated_at, t, locale),
    notes,
  };
}

export function officerCard(
  officer: LegionOfficer,
  century: LegionCentury,
  read: LegionRead,
  t: Translate,
  locale: string,
): LegionCard {
  return {
    title: officer.name
      ? t('legion.card.namedOfficer', {name: officer.name, project: frameName(century, t)})
      : t('legion.card.officerOf', {project: frameName(century, t)}),
    kind: '',
    model: modelWords(officer.model, read, t),
    words: detailWords('officer', officer, read.generated_at, t, locale),
    notes: [],
  };
}

/** The card's second line: "Job · DeepSeek V4.1 Flash", or the model alone. */
export function cardMeta(card: LegionCard, t: Translate): string {
  return card.kind ? t('legion.card.meta', {kind: card.kind, model: card.model}) : card.model;
}

/** A dot's accessible name: the card's lines as one sentence, with the project. */
export function dotLabel(card: LegionCard, project: string, t: Translate): string {
  const words = [card.words, ...card.notes].join(', ');
  if (!card.kind) return t('legion.a11y.officer', {title: card.title, model: card.model, words});
  return t('legion.a11y.unit', {title: card.title, kind: card.kind, model: card.model, words, project});
}

/** The visually hidden summary: "Legion: 4 projects, 12 units, 3 working or waiting for you." */
export function legionSummary(read: LegionRead, t: Translate): string {
  const projects = read.projects_total;
  const units = read.totals.units;
  return t('legion.summary.text', {
    projects: t(projects === 1 ? 'legion.summary.projectOne' : 'legion.summary.projects', {n: projects}),
    units: t(units === 1 ? 'legion.summary.unitOne' : 'legion.summary.units', {n: units}),
    active: read.totals.working + read.totals.waiting,
  });
}

/** One line of the legend's model list. */
export interface LegendEntry {
  id: string;
  label: string;
  maker: string | null;
  paint: string;
}

/**
 * The models in use right now, from the read (never the catalogue: the
 * server lists only models of units in the response), sorted by name, and
 * "model not known" when a unit or an officer has no model.
 */
export function legendEntries(read: LegionRead, t: Translate): LegendEntry[] {
  const entries: LegendEntry[] = Object.keys(read.models).map((id) => {
    const maker = read.models[id].maker;
    return {
      id,
      label: modelWords(id, read, t),
      maker: isModelMaker(maker) ? t(modelMakerKey(maker)) : null,
      paint: modelPaint(id, read),
    };
  });
  entries.sort((a, b) => a.label.localeCompare(b.label, undefined, {sensitivity: 'base'}));
  const unknown = read.centuries.some(
    (c) => frameOfficers(c).some((o) => o.model === null) || c.units.some((u) => u.model === null),
  );
  if (unknown) entries.push({id: 'none', label: t('legion.model.unknown'), maker: null, paint: modelPaint(null, read)});
  return entries;
}
