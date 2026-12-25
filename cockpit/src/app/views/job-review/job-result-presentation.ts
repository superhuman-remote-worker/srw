import type {Job} from '../../core/models/api.model';
import type {
  JobResult,
  JobResultCheck,
  JobResultDeliverable,
  JobResultEvidence,
  JobResultPreview,
  JobResultReasonCode,
  JobResultState,
} from '../../core/models/job-result.model';
import {jobRunsInVm} from '../../core/util/vm-lifecycle';

/** One sentence under the verdict: an i18n key below `jobResult`, with its values. */
export interface ResultLine {
  key: string;
  params: Record<string, string | number>;
  tone: 'problem' | 'look' | 'plain';
  /** Whose word it is. */
  source: ResultSource;
}

/** SRW itself, the agent that did the job, the agent that reviewed it. */
export type ResultSource = 'platform' | 'agent' | 'reviewer';

const REASON_SOURCES: Record<JobResultReasonCode, ResultSource> = {
  could_not_do: 'agent',
  deliverable_missing: 'platform',
  deliverable_empty: 'platform',
  deliverable_unchecked: 'platform',
  evidence_unavailable: 'platform',
  check_failed: 'agent',
  agent_unsure: 'agent',
  nothing_to_check: 'agent',
  review_blocking: 'reviewer',
  review_findings: 'reviewer',
};

/** One row of the list beside the viewer. */
export interface DeskItem {
  id: string;
  group: 'deliverable' | 'evidence';
  name: string;
  /** Where the agent put it; empty for evidence, whose label is its name. */
  path: string;
  state: 'ok' | 'missing' | 'empty' | 'elsewhere' | 'unchecked' | 'unreadable';
  /** Below `jobResult.item`: what to say in place of the content. */
  noteKey: string | null;
  preview: JobResultPreview | null;
  /** Whether the server can send its bytes. */
  downloadable: boolean;
  icon: string;
  mediaType: string | null;
  byteSize: number | null;
  fileCount: number | null;
  width: number | null;
  height: number | null;
  collected: boolean;
}

const PROBLEM_REASONS: ReadonlySet<JobResultReasonCode> = new Set<JobResultReasonCode>([
  'could_not_do',
  'deliverable_missing',
  'deliverable_empty',
  'check_failed',
  'review_blocking',
]);

/** `_one` / `_other`: Transloco has no plural rules of its own here. */
function plural(key: string, count: number): string {
  return `${key}_${count === 1 ? 'one' : 'other'}`;
}

const MAX_NAMES = 3;

function names(values: string[], lang: string): string {
  const shown = values.slice(0, MAX_NAMES);
  if (values.length > MAX_NAMES) return `${shown.join(', ')} …`;
  try {
    return new Intl.ListFormat(lang, {type: 'conjunction'}).format(shown);
  } catch {
    return shown.join(', ');
  }
}

/**
 * The verdict in sentences: first what stands against the result, by name and
 * each from the one who vouches for it, then what SRW found when it looked for
 * the files, then what nobody checked or confirmed: a result that is ready for
 * review must not hide it in a closed row. Checks and reviews that went well
 * are counted on their own rows below the files, so they are not said here
 * again. The agent's own estimate appears only as a doubt (`agent_unsure`); a
 * high one is never mentioned.
 */
export function verdictLines(
  result: JobResult,
  lang: string,
  pullRequest: number | null = null,
): ResultLine[] {
  const lines: ResultLine[] = [];
  const named = (code: JobResultReasonCode): string[] => {
    switch (code) {
      case 'deliverable_missing':
        return result.deliverables.filter((d) => d.status === 'missing').map((d) => d.name);
      case 'deliverable_empty':
        return result.deliverables.filter((d) => d.status === 'empty').map((d) => d.name);
      case 'check_failed':
        return result.checks.filter((c) => c.status === 'failed').map((c) => c.title);
      case 'evidence_unavailable':
        return result.evidence.filter((e) => e.status === 'unavailable').map((e) => e.label);
      default:
        return [];
    }
  };
  const blocked = result.verdict.reasons.some((reason) => reason.code === 'review_blocking');
  for (const reason of result.verdict.reasons) {
    // The page says it first and by itself: the freeze data can say it too.
    if (reason.code === 'could_not_do') continue;
    // Beside a point that must be fixed, a remark is only counted on its row.
    if (reason.code === 'review_findings' && blocked) continue;
    lines.push({
      // A review can end without approval and without naming a point.
      key:
        reason.code === 'review_findings' && reason.count === 0
          ? 'reason.review_returned'
          : plural(`reason.${reason.code}`, reason.count),
      params: {count: reason.count, names: names(named(reason.code), lang)},
      tone: PROBLEM_REASONS.has(reason.code) ? 'problem' : 'look',
      source: REASON_SOURCES[reason.code],
    });
  }

  const fact = (
    source: ResultSource,
    key: string,
    params: ResultLine['params'] = {},
  ) => lines.push({key, params, tone: 'plain', source});

  // Only what the server could look at counts; the rest says so on its row.
  const checked = result.deliverables.filter((d) => d.status !== 'not_checked');
  const found = checked.filter((d) => d.status === 'found').length;
  if (found > 0 && found === checked.length) {
    const key = found === 2 ? 'fact.deliverablesAll_two' : plural('fact.deliverablesAll', found);
    fact('platform', key, {count: found});
  }
  // Counted apart, so the sentence and the list beside the viewer agree.
  const elsewhere = result.deliverables.filter(
    (d) => d.status === 'not_checked' && d.reason && d.reason !== 'storage_unavailable',
  ).length;
  if (elsewhere > 0) {
    const key = plural(found > 0 ? 'fact.elsewhereMore' : 'fact.elsewhere', elsewhere);
    fact('platform', key, {count: elsewhere});
  }

  if (pullRequest && result.deliverables.length === 0) {
    fact('platform', 'fact.pullRequest', {number: pullRequest});
  }

  const quotes = result.citations;
  if (quotes && quotes.verified < quotes.total) {
    // Not found in the source, or not checked yet: the server counts both.
    const open = quotes.total - quotes.verified;
    fact('platform', plural('fact.quotesUnconfirmed', open), {count: open, total: quotes.total});
  }

  const unchecked = result.checks.filter((c) => c.status === 'not_checked');
  if (unchecked.length > 0) {
    fact('agent', plural('fact.notChecked', unchecked.length), {
      count: unchecked.length,
      names: names(unchecked.map((c) => c.title), lang),
    });
  }

  if (
    result.checks.length === 0 &&
    !result.verdict.reasons.some((reason) => reason.code === 'nothing_to_check')
  ) {
    fact('agent', 'fact.noChecks');
  }
  return lines;
}

export interface RowCount {
  key: string;
  count: number;
  tone: 'problem' | 'look' | 'plain';
}

const counts = (rows: RowCount[]): RowCount[] => rows.filter((row) => row.count > 0);

/** "1 failed, 3 passed, 1 not checked": the agent's checks on one line. */
export function checkCounts(checks: JobResultCheck[]): RowCount[] {
  const of = (status: JobResultCheck['status']) => checks.filter((c) => c.status === status).length;
  return counts([
    {key: 'checks.count.failed', count: of('failed'), tone: 'problem'},
    {key: 'checks.count.passed', count: of('passed'), tone: 'plain'},
    {key: 'checks.count.not_checked', count: of('not_checked'), tone: 'plain'},
  ]);
}

/** What the reviewing agent left open, on one line. */
export function reviewCounts(review: NonNullable<JobResult['review']>): RowCount[] {
  const blocking = review.open_findings.filter((finding) => finding.blocking).length;
  const remarks = review.open_findings.length - blocking;
  if (blocking + remarks === 0) {
    return review.state === 'approved'
      ? [{key: 'review.count.none', count: 0, tone: 'plain'}]
      : [{key: 'review.count.returned', count: 0, tone: 'look'}];
  }
  return counts([
    {key: plural('review.count.mustFix', blocking), count: blocking, tone: 'problem'},
    {key: plural('review.count.remark', remarks), count: remarks, tone: 'plain'},
  ]);
}

/** Statuses whose `error_message` says why the job stands where it does. */
const EXPLAINED = new Set(['failed', 'paused', 'pending_review', 'blocked_undelivered']);

/**
 * Why a job failed, paused or is held for review, when the server said so. A
 * job that has not started says what it waits for when that is its VM, as in
 * the jobs list.
 */
export function statedReason(
  job:
    | Pick<Partial<Job>, 'error_message' | 'vm_creation' | 'workspace_contract'> & {status: string}
    | null
    | undefined,
): string | null {
  if (!job) return null;
  const reason = job.error_message?.trim() || null;
  if (job.status === 'created') {
    if (job.vm_creation) return reason ?? job.vm_creation.message;
    return jobRunsInVm(job) ? reason : null;
  }
  return EXPLAINED.has(job.status) ? reason : null;
}

/**
 * How the server begins when it cannot start a resumed job until an operator
 * did something. It writes that after the Resume, so it is not the old reason.
 */
const CANNOT_START = "This job can't start: ";

export function cannotStart(job: {error_message?: string | null} | null | undefined): boolean {
  return !!job?.error_message?.trim().startsWith(CANNOT_START);
}

/** The server's sentence for a task the agent could not do, before its summary. */
const COULD_NOT_DO = 'The agent could not do the task: ';

/**
 * Whether a reason says no more than the summary, which the page shows itself.
 * Not compared word for word: the server takes secrets out of the summary, and
 * not out of the reason, which must not show them beside it.
 */
export function repeatsSummary(reason: string, summary: string | null): boolean {
  return !!summary && reason.startsWith(COULD_NOT_DO);
}

/** A server's message in parts: what stands between backticks is a name. */
export function codeSpans(text: string): {text: string; code: boolean}[] {
  const parts = text.split('`');
  if (parts.length % 2 === 0) return [{text, code: false}];
  return parts.map((part, index) => ({text: part, code: index % 2 === 1})).filter((part) => part.text);
}

const bare = (text: string): string => text.replace(/[\s.…]+$/u, '');

/**
 * The task as the page shows it under the title, or null when the title says
 * it all. A job nobody named takes its title from the task's first line,
 * which is then not repeated.
 */
export function taskText(description: string | null | undefined, title: string): string | null {
  const task = description?.trim() ?? '';
  if (!task || bare(task) === bare(title)) return null;
  const [first, ...rest] = task.split('\n');
  const more = rest.join('\n').trim();
  return more && bare(first) === bare(title) ? more : task;
}

/** The verdict's paragraphs: one voice each, what stands against it first. */
export function verdictParagraphs(
  lines: ResultLine[],
): {source: ResultSource; lines: ResultLine[]}[] {
  const sources = [...new Set(lines.map((line) => line.source))];
  return sources.map((source) => ({source, lines: lines.filter((line) => line.source === source)}));
}

/** Where the job stands, which decides how the verdict is worded. */
export type ResultPhase = 'waiting' | 'working' | 'checking' | 'done' | 'stopped';

export function resultPhase(status: string | null | undefined): ResultPhase {
  switch (status) {
    case 'pending_review':
      return 'waiting';
    // A second agent looks at the result before anyone is asked.
    case 'reviewing':
      return 'checking';
    case 'completed':
      return 'done';
    case 'failed':
    case 'cancelled':
    case 'blocked_undelivered':
      return 'stopped';
    default:
      return 'working';
  }
}

export function verdictTitleKey(phase: ResultPhase, state: JobResultState): string {
  return phase === 'waiting' || phase === 'done'
    ? `jobResult.verdict.${phase}.${state}`
    : `jobResult.verdict.${phase}`;
}

const PREVIEW_ICONS: Record<JobResultPreview, string> = {
  image: 'image',
  markdown: 'article',
  text: 'description',
  pdf: 'picture_as_pdf',
  html: 'web',
  audio: 'graphic_eq',
  video: 'movie',
};

function deliverableItem(item: JobResultDeliverable): DeskItem {
  let state: DeskItem['state'] = 'ok';
  let noteKey: string | null = null;
  if (item.status === 'missing' || item.status === 'empty') {
    state = item.status;
    noteKey = item.status;
  } else if (item.status === 'not_checked') {
    state = item.reason === 'storage_unavailable' || !item.reason ? 'unchecked' : 'elsewhere';
    noteKey = item.reason ?? 'storage_unavailable';
  } else if (item.type === 'folder') {
    noteKey = 'folder';
  } else if (item.reason === 'too_large') {
    noteKey = 'too_large';
  } else if (!item.preview) {
    noteKey = 'noPreview';
  }
  const typeIcon =
    item.type === 'folder' ? 'folder'
    : item.type === 'pull_request' ? 'merge_type'
    : item.type === 'note' ? 'sticky_note_2'
    : null;
  return {
    id: item.id,
    group: 'deliverable',
    name: item.name,
    path: item.path,
    state,
    noteKey,
    preview: state === 'ok' ? item.preview : null,
    downloadable: state === 'ok' && item.type === 'file' && item.reason !== 'too_large',
    icon: typeIcon ?? (item.preview ? PREVIEW_ICONS[item.preview] : 'draft'),
    mediaType: item.media_type,
    byteSize: item.byte_size,
    fileCount: item.file_count,
    width: null,
    height: null,
    collected: false,
  };
}

function evidenceItem(item: JobResultEvidence): DeskItem {
  const readable = item.status === 'available';
  return {
    id: item.id,
    group: 'evidence',
    name: item.label,
    path: '',
    state: readable ? 'ok' : 'unreadable',
    noteKey: readable ? (item.preview ? null : 'noPreview') : 'unreadable',
    preview: readable ? item.preview : null,
    downloadable: readable,
    icon: item.preview ? PREVIEW_ICONS[item.preview] : 'draft',
    mediaType: item.media_type,
    byteSize: item.byte_size,
    fileCount: null,
    width: item.width,
    height: item.height,
    collected: item.origin === 'collected',
  };
}

const ROW_NAME_CHARS = 40;

/** A long file name for the list, cut in the middle: its ending says what it is. */
export function rowName(item: DeskItem): string {
  if (!item.path || item.name.length <= ROW_NAME_CHARS) return item.name;
  return `${item.name.slice(0, ROW_NAME_CHARS - 15)}…${item.name.slice(-14)}`;
}

export function deskItems(result: JobResult): DeskItem[] {
  return [...result.deliverables.map(deliverableItem), ...result.evidence.map(evidenceItem)];
}

/**
 * What the viewer opens on: a picture of the work if there is one, else the
 * first deliverable that can be shown, else the first item of any kind.
 */
export function leadItem(items: DeskItem[]): DeskItem | null {
  return (
    items.find((i) => i.group === 'evidence' && i.preview === 'image') ??
    items.find((i) => i.group === 'deliverable' && i.preview !== null) ??
    items.find((i) => i.preview !== null) ??
    items[0] ??
    null
  );
}

/**
 * A long page capture shrunk to the stage's height is an unreadable sliver:
 * it is shown at the stage's width and scrolls. A phone's screen, tall but
 * narrow, still fits whole; a whole page captured on a phone does not.
 */
export function isLongCapture(width: number | null, height: number | null): boolean {
  return !!width && !!height && height / width > (width >= 600 ? 1.4 : 2.6);
}

export function formatBytes(bytes: number | null | undefined, lang: string): string | null {
  if (bytes == null || !Number.isFinite(bytes) || bytes < 0) return null;
  const units = ['B', 'KB', 'MB', 'GB'];
  let value = bytes;
  let unit = 0;
  while (value >= 1000 && unit < units.length - 1) {
    value /= 1000;
    unit += 1;
  }
  const digits = unit > 0 && value < 10 ? 1 : 0;
  return `${new Intl.NumberFormat(lang, {maximumFractionDigits: digits}).format(value)} ${units[unit]}`;
}

/** "1440 × 900, 212 KB": the facts a person uses to judge a file. */
export function itemFacts(item: DeskItem, lang: string): string {
  return [
    item.width && item.height ? `${item.width} × ${item.height}` : null,
    item.state === 'ok' ? formatBytes(item.byteSize, lang) : null,
  ]
    .filter(Boolean)
    .join(', ');
}

const EXTENSIONS: Record<string, string> = {
  'image/png': 'png',
  'image/jpeg': 'jpg',
  'image/gif': 'gif',
  'image/webp': 'webp',
  'application/pdf': 'pdf',
  'text/markdown': 'md',
  'text/html': 'html',
  'text/plain': 'txt',
};

/** A deliverable keeps its file name; evidence is named by its label. */
export function downloadName(item: DeskItem): string {
  const file = item.path.split('/').pop();
  if (file) return file;
  const base = item.name.replace(/[\\/:*?"<>|\s]+/g, ' ').trim() || 'evidence';
  const extension = item.mediaType ? EXTENSIONS[item.mediaType] : undefined;
  return extension && !base.toLowerCase().endsWith(`.${extension}`) ? `${base}.${extension}` : base;
}
