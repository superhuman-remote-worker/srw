import {describe, expect, it} from 'vitest';

import de from '../../../assets/i18n/de-DE.json';
import en from '../../../assets/i18n/en.json';
import problemFixture from '../../core/models/fixtures/job-result-problem.json';
import readyFixture from '../../core/models/fixtures/job-result.json';
import type {Job} from '../../core/models/api.model';
import type {JobResult} from '../../core/models/job-result.model';
import {formatBytes} from '../../core/util/format-bytes';
import {
  DeskItem,
  ResultPhase,
  checkCounts,
  codeSpans,
  cssWidth,
  deskItems,
  downloadName,
  headline,
  headlineParts,
  isLongCapture,
  itemFacts,
  leadItem,
  repeatsSummary,
  resultPhase,
  reviewCounts,
  rowName,
  statedReason,
  summaryLead,
  taskLead,
  taskText,
  verdictLines,
  verdictTitleKey,
} from './job-result-presentation';

// Both samples are written by the orchestrator's wire test, so a changed
// response fails here and not on someone's screen.
const ready = readyFixture as JobResult;
const problem = problemFixture as JobResult;

function text(bundle: Record<string, unknown>, key: string): unknown {
  return key.split('.').reduce<unknown>((node, part) => (node as Record<string, unknown>)?.[part], bundle);
}

const keys = (result: JobResult) => verdictLines(result, 'en').map((line) => line.key);

describe('verdictLines', () => {
  it('says what SRW found for a ready result, and what nobody checked', () => {
    expect(verdictLines(ready, 'en').map((line) => [line.source, line.key, line.params['names']])).toEqual([
      ['platform', 'fact.deliverablesAll_other', undefined],
      ['agent', 'fact.notChecked_one', 'Safari on a real iPhone'],
    ]);
    const checked: JobResult = {...ready, checks: ready.checks.filter((check) => check.status === 'passed')};
    expect(keys(checked)).toEqual(['fact.deliverablesAll_other']);
  });

  it('says how many quotes are not confirmed, which is not the same as wrong', () => {
    // The count holds quotes that nobody checked yet beside those not found.
    for (const key of ['quotesUnconfirmed_one', 'quotesUnconfirmed_other'] as const) {
      expect(en.jobResult.fact[key]).toContain('not confirmed');
    }
    const result: JobResult = {...ready, checks: [ready.checks[0]], citations: {total: 12, verified: 11}};
    const line = verdictLines(result, 'en').at(-1)!;
    expect([line.key, line.source, line.params]).toEqual([
      'fact.quotesUnconfirmed_one', 'platform', {count: 1, total: 12},
    ]);
  });

  it('puts what stands against the result first, by name', () => {
    const lines = verdictLines(problem, 'en');
    expect(lines[0]).toMatchObject({
      key: 'reason.deliverable_missing_one',
      params: {names: 'handoff.md'},
      tone: 'problem',
    });
    // With a file missing, nothing says the files are in place.
    expect(lines.some((line) => line.key.startsWith('fact.deliverables'))).toBe(false);
  });

  it('has a line for each problem, and the plain facts after them', () => {
    const lines = verdictLines(problem, 'en');
    expect(lines.map((line) => [line.tone, line.key])).toEqual([
      ['problem', 'reason.deliverable_missing_one'],
      ['problem', 'reason.check_failed_one'],
      // A remark beside a point to fix is counted on the review's row.
      ['problem', 'reason.review_blocking_named'],
      ['look', 'reason.evidence_unavailable_one'],
      ['look', 'reason.agent_unsure_one'],
      ['plain', 'fact.quotesUnconfirmed_one'],
      ['plain', 'fact.notChecked_one'],
    ]);
  });

  it('says the one point a second agent wants fixed, as far as a line goes', () => {
    const line = (texts: string[], count = texts.length) => {
      const {key, params} = verdictLines({
        ...problem,
        verdict: {state: 'problem', reasons: [{code: 'review_blocking', count}]},
        review: {state: 'returned', rounds: 1, open_findings: [
          {id: 'r', severity: 'low', text: 'A remark.', blocking: false},
          ...texts.map((text, i) => ({id: `f${i}`, severity: 'high', text, blocking: true})),
        ]},
      }, 'en')[0];
      return [key, params['names']];
    };
    expect(line(['The total is wrong.\nSee `sum()`.'])).toEqual(['reason.review_blocking_named', 'The total is wrong. See `sum()`.']);
    const [key, long] = line([`${'word '.repeat(60)}end.`]);
    expect(key).toBe('reason.review_blocking_named');
    expect(`${long}`).toMatch(/word …$/);
    expect(`${long}`.length).toBeLessThanOrEqual(162);
    // Several are counted; one without words is only counted as well.
    expect(line(['One.', 'Two.'])[0]).toBe('reason.review_blocking_other');
    expect(line([], 1)[0]).toBe('reason.review_blocking_one');
    expect(line([' '])[0]).toBe('reason.review_blocking_one');
  });

  it('puts the name of a failed check in quotation marks: it says what should be so', () => {
    const failed = (titles: string[]): JobResult => ({
      ...problem,
      verdict: {state: 'problem', reasons: [{code: 'check_failed', count: titles.length}]},
      checks: titles.map((title) => ({title, status: 'failed', detail: null, evidence_ids: []})),
    });
    const named = (titles: string[], lang: string) => verdictLines(failed(titles), lang)[0].params['names'];
    expect(named(['The card prints on one page.'], 'en')).toBe('“The card prints on one page”');
    expect(named(['A', 'B'], 'de-DE')).toBe('„A“ und „B“');
  });

  it('names a remark when it is all the reviewer left', () => {
    const reasons = problem.verdict.reasons.filter((reason) => reason.code === 'review_findings');
    const result: JobResult = {...problem, verdict: {state: 'look', reasons}};
    expect(keys(result)).toContain('reason.review_findings_one');
  });

  it('counts a deliverable kept elsewhere apart from the ones that were checked', () => {
    const [first, second, third] = ready.deliverables;
    const result: JobResult = {
      ...ready,
      checks: [],
      review: null,
      deliverables: [first, second, {...third, status: 'not_checked', reason: 'in_repository'}],
    };
    const lines = verdictLines(result, 'en');
    expect(lines.map((line) => line.key)).toEqual([
      'fact.deliverablesSome',
      'fact.elsewhereMore_one',
      'fact.noChecks',
    ]);
    // The same count as beside the viewer.
    expect(lines[0].params).toEqual({count: 2, total: 3});
    // Beside a missing one, nothing before it says what "1" counts.
    const missing: JobResult = {...result, deliverables: [{...first, status: 'missing'}, second, result.deliverables[2]]};
    expect(keys(missing)).toContain('fact.elsewhere_one');
  });

  it('does not claim a deliverable is in place when storage was out of reach', () => {
    const result: JobResult = {
      ...ready,
      checks: [],
      review: null,
      verdict: {state: 'look', reasons: [{code: 'deliverable_unchecked', count: 3}]},
      deliverables: ready.deliverables.map((d) => ({
        ...d,
        status: 'not_checked' as const,
        reason: 'storage_unavailable' as const,
      })),
    };
    expect(keys(result)).toEqual(['reason.deliverable_unchecked_other', 'fact.noChecks']);
  });

  it('says so when there is nothing on the rows below either', () => {
    const bare: JobResult = {...ready, checks: [], review: null, deliverables: []};
    expect(keys(bare)).toEqual(['fact.noChecks']);
    const line = verdictLines(bare, 'en', 12)[0];
    expect([line.key, line.params]).toEqual(['fact.pullRequest', {number: 12}]);
    // Its own sentence says it already.
    const nothing: JobResult = {
      ...bare,
      verdict: {state: 'look', reasons: [{code: 'nothing_to_check', count: 1}]},
    };
    expect(keys(nothing)).toEqual(['reason.nothing_to_check_one']);
  });

  it('does not count zero remarks when a review ended without approval', () => {
    const result: JobResult = {
      ...ready,
      verdict: {state: 'look', reasons: [{code: 'review_findings', count: 0}]},
      review: {state: 'returned', rounds: 3, open_findings: []},
    };
    expect(keys(result)[0]).toBe('reason.review_returned');
  });

  it('shortens a long list of names', () => {
    const missing = {...problem.deliverables[2], status: 'missing' as const};
    const result: JobResult = {
      ...problem,
      verdict: {state: 'problem', reasons: [{code: 'deliverable_missing', count: 5}]},
      deliverables: ['a', 'b', 'c', 'd', 'e'].map((name) => ({...missing, id: name, name})),
    };
    expect(verdictLines(result, 'en')[0].params['names']).toBe('a, b, c …');
  });
});

describe('the headline of a result with problems', () => {
  const parts = (codes: [string, number][], base = problem) =>
    headlineParts({...base, verdict: {state: 'problem', reasons: codes.map(([code, count]) => ({code, count}) as never)}});

  it('names the reasons, the first two, and counts the rest', () => {
    expect(parts([['deliverable_missing', 1], ['check_failed', 1], ['agent_unsure', 1]])).toEqual([
      {key: 'headline.deliverable_missing_one', params: {count: 1, names: 'handoff.md'}},
      {key: 'headline.check_failed_one', params: {count: 1, names: ''}},
    ]);
    expect(parts([['deliverable_missing', 2], ['deliverable_empty', 1], ['check_failed', 3], ['review_blocking', 1]])
      .map(({key, params}) => [key, params['count']])).toEqual([
      ['headline.deliverable_missing_other', 2],
      ['headline.deliverable_empty_one', 1],
      ['headline.more_other', 4],
    ]);
  });

  it('is only that the agent could not do the task, when it says so', () => {
    expect(parts([['deliverable_missing', 1], ['could_not_do', 1]]).map(({key}) => key)).toEqual(['headline.could_not_do']);
  });

  it('reads as one sentence', () => {
    expect(headline(['gift-card.pdf is missing', 'a check failed'], 'en', 'gift-card.pdf')).toBe('gift-card.pdf is missing and a check failed');
    expect(headline(['a check failed'], 'en')).toBe('A check failed');
    expect(headline(['eine Prüfung ist rot', 'b ist leer'], 'de-DE')).toBe('Eine Prüfung ist rot und b ist leer');
  });
});

describe('taskLead', () => {
  it('runs the paragraphs of a long task on, so that the cut falls inside a sentence', () => {
    const first = 'Find out where people leave the checkout, with numbers from the last three months, and say why they do. '.trim();
    const task = `${first}\n\nThe report goes to the board, so it must be one page.\n- With a table`;
    expect(taskLead(task)).toBe(`${first} The report goes to the board, so it must be one page.\n- With a table`);
  });

  it('keeps the lines of a short one, without the blank ones', () => {
    expect(taskLead('Fix the login.\n\nUse the new design.')).toBe('Fix the login.\nUse the new design.');
  });
});

describe('summaryLead', () => {
  it('is the first two sentences of the summary', () => {
    expect(summaryLead('The page is done. It has three plans. Prices come from one file.')).toBe(
      'The page is done. It has three plans.',
    );
    expect(summaryLead('The page is done.\n\n- One\n- Two')).toBe('The page is done.');
  });

  it('is the whole summary when that is all there is', () => {
    const text = 'People leave at the address step. Making that field optional comes first.';
    expect(summaryLead(`  ${text}\n`)).toBe(text);
    const long = `${'word '.repeat(30).trim()}. ${'More '.repeat(30).trim()}.`;
    expect(summaryLead(long)).toBe(`${'word '.repeat(30).trim()}.`);
  });

  it('skips a heading: the page has its own', () => {
    expect(summaryLead('## Summary\n\nThe page is done.')).toBe('The page is done.');
    expect(summaryLead('# Result\nThe page is done.\n\nMore.')).toBe('The page is done.');
    expect(summaryLead('**Summary**\n\nThe page is done.')).toBe('The page is done.');
  });

  it('never ends inside a name, a number, an abbreviation or a mark', () => {
    expect(summaryLead('Uses `a. B` and v2.1 of it. See [the. File](x.md). Done now.')).toBe(
      'Uses `a. B` and v2.1 of it. See [the. File](x.md).',
    );
    expect(summaryLead('Die Seite nutzt z. B. Inter. Sie ist fertig. Mehr.')).toBe('Die Seite nutzt z. B. Inter. Sie ist fertig.');
    expect(summaryLead('**One. Two.** Three is here. Four is here.')).toBe('**One. Two.** Three is here.');
  });

  it('cuts a sentence that does not end, between two words and outside of marks', () => {
    const lead = summaryLead(`Created \`output/prices.html\` ${'with many words '.repeat(40)}`);
    expect(lead.length).toBeLessThanOrEqual(281);
    expect(lead.endsWith(' …') || lead.endsWith('…')).toBe(true);
    expect(lead).not.toMatch(/\bw…|\bwor…/);
    const marked = summaryLead(`${'word '.repeat(50)}\`${'x'.repeat(80)} y\` end`);
    expect(marked).not.toContain('`');
  });

  it('takes the first points of a list, and a table as it is', () => {
    expect(summaryLead('- One\n- Two\n- Three')).toBe('- One\n- Two');
    expect(summaryLead('1. One\n   more\n2. Two\n3. Three')).toBe('1. One\n   more\n2. Two');
    const table = '| City | Rooms |\n| --- | --- |\n| Bonn | 42 |';
    expect(summaryLead(`${table}\n\nThat is all.`)).toBe(table);
    const code = '```\na\n\nb\n```';
    expect(summaryLead(`${code}\n\nThat is all.`)).toBe(code);
  });
});

describe('the rows below the files', () => {
  const row = (counts: {key: string; count: number}[]) => counts.map(({key, count}) => [key, count]);

  it('counts the checks, what failed first, and leaves out what there is none of', () => {
    expect(row(checkCounts(problem.checks))[0]).toEqual(['checks.count.failed', 1]);
    expect(checkCounts(ready.checks).map(({key}) => key)).toEqual([
      'checks.count.passed',
      'checks.count.not_checked',
    ]);
    expect(checkCounts([])).toEqual([]);
  });

  it('tells a clean review from one that ended without approval', () => {
    expect(row(reviewCounts(problem.review!))).toEqual([
      ['review.count.mustFix_one', 1],
      ['review.count.remark_one', 1],
    ]);
    const review = {rounds: 1, open_findings: []};
    expect(row(reviewCounts({...review, state: 'approved'}))).toEqual([['review.count.none', 0]]);
    expect(row(reviewCounts({...review, state: 'returned'}))).toEqual([['review.count.returned', 0]]);
  });
});

describe('statedReason', () => {
  const why = 'The workspace image could not be pulled.';

  it.each(['failed', 'paused', 'pending_review', 'blocked_undelivered'])('says why a job is %s', (status) => {
    expect(statedReason({status, error_message: ` ${why}\n`})).toBe(why);
  });

  it('says what a job that has not started waits for, when that is its VM', () => {
    const vm = {workspace_contract: {assigned_backend: 'vm'} as Job['workspace_contract']};
    const creation = {vm_creation: {message: 'Waiting for the VM controller.'} as Job['vm_creation']};
    expect(statedReason({status: 'created', error_message: why, ...vm})).toBe(why);
    expect(statedReason({status: 'created', error_message: why, ...creation})).toBe(why);
    expect(statedReason({status: 'created', ...creation})).toBe('Waiting for the VM controller.');
    expect(statedReason({status: 'created', ...vm})).toBeNull();
    // As in the jobs list: nothing new for a job without a VM.
    expect(statedReason({status: 'created', error_message: why})).toBeNull();
  });

  it('stays silent without a reason, and on a job the message no longer describes', () => {
    expect(statedReason(null)).toBeNull();
    expect(statedReason({status: 'failed', error_message: '  '})).toBeNull();
    expect(statedReason({status: 'failed'})).toBeNull();
    expect(statedReason({status: 'processing', error_message: why})).toBeNull();
    expect(statedReason({status: 'completed', error_message: why})).toBeNull();
  });
});

describe('repeatsSummary', () => {
  const reason = 'The agent could not do the task: The login with hunter2 was refused.';

  it('knows its summary again when the server took a secret out of it', () => {
    expect(repeatsSummary(reason, 'The login with hunter2 was refused.')).toBe(true);
    expect(repeatsSummary(reason, 'The login with [REDACTED] was refused.')).toBe(true);
  });

  it('keeps a reason that says something else, or stands alone', () => {
    expect(repeatsSummary('The workspace ran out of memory.', 'The login was refused.')).toBe(false);
    expect(repeatsSummary(reason, null)).toBe(false);
  });
});

describe('taskText', () => {
  it('is left out when the title says it all', () => {
    expect(taskText('Translate the guide.', 'Translate the guide')).toBeNull();
    expect(taskText('  ', 'Translate the guide')).toBeNull();
    expect(taskText(null, 'x')).toBeNull();
  });

  it('does not repeat a first line that became the title', () => {
    expect(taskText('Translate the guide\n\nDutch and Danish.', 'Translate the guide')).toBe('Dutch and Danish.');
  });

  it('is whole when the title shortened its first line, or has its own words', () => {
    const long = 'Look through the feedback forms and tell me what people say\nKeep it short.';
    expect(taskText(long, 'Look through the feedback forms…')).toBe(long);
    expect(taskText('Dutch and Danish.', 'Translate the guide')).toBe('Dutch and Danish.');
  });
});

describe('every sentence the page can say exists in both languages', () => {
  const codes = [
    'deliverable_missing', 'deliverable_empty', 'check_failed', 'review_blocking',
    'deliverable_unchecked', 'evidence_unavailable', 'review_findings', 'agent_unsure',
    'nothing_to_check',
  ];
  const headlines = ['deliverable_missing', 'deliverable_empty', 'check_failed', 'review_blocking', 'more'];
  const found = [
    ...codes.flatMap((code) => [`reason.${code}_one`, `reason.${code}_other`]),
    ...headlines.flatMap((code) => [`headline.${code}_one`, `headline.${code}_other`]),
    'headline.could_not_do', 'headline.done',
    'fact.deliverablesAll_one', 'fact.deliverablesAll_two', 'fact.deliverablesAll_other', 'fact.deliverablesSome',
    'fact.elsewhere_one', 'fact.elsewhere_other',
    'fact.elsewhereMore_one', 'fact.elsewhereMore_other', 'fact.noChecks',
    'checks.count.passed', 'checks.count.failed', 'checks.count.not_checked',
    'review.count.none', 'review.count.returned', 'review.count.mustFix_one',
    'review.count.mustFix_other', 'review.count.remark_one', 'review.count.remark_other',
    'reason.review_blocking_named', 'part.task', 'part.result', 'part.status', 'part.next', 'task.more', 'task.less', 'summary.more',
    'decision.noteProblem_one', 'decision.noteProblem_other',
    'fact.pullRequest', 'none.title', 'none.titleEnded', 'none.text', 'none.textEnded',
    'failed.stale', 'viewer.damaged', 'verdict.sentBack',
    'reason.review_returned',
    ...['missing', 'empty', 'elsewhere', 'unchecked', 'unreadable'].map((s) => `state.${s}`),
    ...[
      'missing', 'empty', 'in_repository', 'knowledge_note', 'pull_request',
      'storage_unavailable', 'unreadable', 'folder', 'noPreview', 'too_large',
    ].flatMap((note) => [`item.${note}.title`, `item.${note}.text`]),
  ];
  const phases: ResultPhase[] = ['waiting', 'working', 'checking', 'done', 'stopped'];
  const titles = phases.flatMap((phase) =>
    (['ready', 'look', 'problem'] as const).map((state) => verdictTitleKey(phase, state)),
  );

  it.each([['en', en], ['de-DE', de]] as const)('%s', (_name, bundle) => {
    const missing = [...found.map((key) => `jobResult.${key}`), ...titles].filter(
      (key) => typeof text(bundle, key) !== 'string',
    );
    expect(missing).toEqual([]);
  });
});

describe('resultPhase', () => {
  it.each([
    ['pending_review', 'waiting'],
    ['completed', 'done'],
    ['cancelled', 'stopped'],
    ['blocked_undelivered', 'stopped'],
    ['processing', 'working'],
    [undefined, 'working'],
  ] as const)('%s is %s', (status, phase) => expect(resultPhase(status)).toBe(phase));
});

describe('deskItems and leadItem', () => {
  it('lists deliverables before evidence and opens on a picture of the work', () => {
    const items = deskItems(ready);
    expect(items.map((item) => item.group)).toEqual([
      ...Array<string>(3).fill('deliverable'),
      ...Array<string>(7).fill('evidence'),
    ]);
    expect(leadItem(items)?.name).toBe('Light mode, 1440 wide');
  });

  it('opens on the first readable deliverable when there is no picture', () => {
    const items = deskItems({...problem, evidence: []});
    expect(leadItem(items)?.preview).not.toBeNull();
    expect(leadItem(items)?.group).toBe('deliverable');
  });

  it('keeps a missing deliverable in the list, with nothing to open or save', () => {
    const missing = deskItems(problem).find((item) => item.name === 'handoff.md');
    expect(missing).toMatchObject({state: 'missing', noteKey: 'missing', preview: null, downloadable: false});
  });

  it('offers no download for what the server cannot send', () => {
    const [file] = ready.deliverables;
    const items = deskItems({
      ...ready,
      evidence: [{...ready.evidence[0], status: 'unavailable', reason: 'x'}],
      deliverables: [
        {...file, type: 'folder', preview: null, file_count: 4},
        {...file, type: 'repository_file', status: 'not_checked', reason: 'in_repository', preview: null},
      ],
    });
    expect(items.map((item) => [item.noteKey, item.downloadable])).toEqual([
      ['folder', false],
      ['in_repository', false],
      ['unreadable', false],
    ]);
  });
});

describe('a file the server does not send', () => {
  const item = deskItems({
    ...ready,
    deliverables: [{...ready.deliverables[0], preview: null, reason: 'too_large'}],
  })[0];

  it('has a sentence instead of a download that can only fail', () => {
    expect([item.state, item.noteKey, item.downloadable]).toEqual(['ok', 'too_large', false]);
  });
});

describe('rowName', () => {
  const named = (name: string, path = name) => rowName({...deskItems(ready)[0], name, path});

  it('cuts a long file name in the middle and keeps its ending', () => {
    expect(named('Datenschutzfolgenabschätzung-Besucherzentrum-2026.docx')).toBe(
      'Datenschutzfolgenabschätz…trum-2026.docx',
    );
    expect(named('report.pdf')).toBe('report.pdf');
  });

  it('leaves the label of a piece of evidence alone', () => {
    const label = 'The whole membership page on a phone, from top to bottom';
    expect(named(label, '')).toBe(label);
  });
});

describe('file facts', () => {
  const item = deskItems(ready).find((i) => i.name === 'Light mode, 1440 wide') as DeskItem;

  it('reads as size and weight, in the reader\'s number format', () => {
    expect(itemFacts(item, 'en')).toBe('1440 × 900, 163 KB');
    expect(formatBytes(2_450_000, 'de-DE')).toBe('2,5 MB');
    expect(formatBytes(null, 'en')).toBeNull();
  });

  it('names a saved file by its path, and evidence by its label', () => {
    expect(downloadName(deskItems(ready)[0])).toBe('pricing.html');
    expect(downloadName(item)).toBe('Light mode, 1440 wide.png');
    expect(downloadName({...item, name: '../a/b: "c"'})).toBe('.. a b c.png');
  });

  it('scrolls a long page capture and fits a phone screenshot', () => {
    expect(isLongCapture(1440, 4200)).toBe(true);
    expect(isLongCapture(390, 844)).toBe(false);
    expect(isLongCapture(390, 6000)).toBe(true);
    expect(isLongCapture(1440, 900)).toBe(false);
    expect(isLongCapture(null, 900)).toBe(false);
  });

  it('knows a phone behind the pixels of its screen', () => {
    // At twice and three times the density.
    expect([780, 1170, 1080, 750].map(cssWidth)).toEqual([390, 390, 360, 375]);
    // Windows of a computer and a tablet are as wide as they say.
    expect([1440, 1280, 1024, 1200, 768, 960, 390, null].map(cssWidth)).toEqual([1440, 1280, 1024, 1200, 768, 960, 390, null]);
    expect(isLongCapture(1170, 2532)).toBe(false);
    expect(isLongCapture(780, 2364)).toBe(true);
  });
});

describe('codeSpans', () => {
  it('sets the names between backticks apart', () => {
    expect(codeSpans('The model `night-owl-2` cannot be used.')).toEqual([
      {text: 'The model ', code: false},
      {text: 'night-owl-2', code: true},
      {text: ' cannot be used.', code: false},
    ]);
  });

  it('leaves a text with a single backtick as it is', () => {
    expect(codeSpans('A stray ` here')).toEqual([{text: 'A stray ` here', code: false}]);
  });
});
