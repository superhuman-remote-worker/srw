import {describe, expect, it} from 'vitest';

import de from '../../../assets/i18n/de-DE.json';
import en from '../../../assets/i18n/en.json';
import problemFixture from '../../core/models/fixtures/job-result-problem.json';
import readyFixture from '../../core/models/fixtures/job-result.json';
import type {JobResult} from '../../core/models/job-result.model';
import {
  DeskItem,
  ResultPhase,
  deskItems,
  downloadName,
  formatBytes,
  isLongCapture,
  itemFacts,
  leadItem,
  resultPhase,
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
  it('states what is in place, and what was not checked, for a ready result', () => {
    expect(keys(ready)).toEqual([
      'fact.deliverablesAll_other',
      'fact.checksPassed_other',
      'fact.checksSkipped_one',
      'fact.reviewClean',
    ]);
  });

  it('puts what stands against the result first, by name', () => {
    const lines = verdictLines(problem, 'en');
    expect(lines[0]).toMatchObject({
      key: 'reason.deliverable_missing_one',
      params: {names: 'handoff.md'},
      tone: 'problem',
    });
    const firstFact = lines.findIndex((line) => line.tone === 'plain');
    expect(lines.slice(firstFact).every((line) => line.tone === 'plain')).toBe(true);
    // A result with a failed check never reads "all passed".
    expect(lines.map((line) => line.key)).toContain('fact.checksSome');
  });

  it('counts a deliverable kept elsewhere apart from the ones that were checked', () => {
    const [first, second, third] = ready.deliverables;
    const result: JobResult = {
      ...ready,
      checks: [],
      review: null,
      deliverables: [first, second, {...third, status: 'not_checked', reason: 'in_repository'}],
    };
    expect(keys(result)).toEqual(['fact.deliverablesAll_two', 'fact.elsewhereMore_one']);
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
    expect(keys(result)).toEqual(['reason.deliverable_unchecked_other']);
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

describe('every sentence the page can say exists in both languages', () => {
  const codes = [
    'deliverable_missing', 'deliverable_empty', 'check_failed', 'review_blocking',
    'deliverable_unchecked', 'evidence_unavailable', 'review_findings', 'agent_unsure',
    'nothing_to_check',
  ];
  const found = [
    ...codes.flatMap((code) => [`reason.${code}_one`, `reason.${code}_other`]),
    'fact.deliverablesAll_one', 'fact.deliverablesAll_two', 'fact.deliverablesAll_other',
    'fact.deliverablesSome', 'fact.elsewhere_one', 'fact.elsewhere_other',
    'fact.elsewhereMore_one', 'fact.elsewhereMore_other', 'fact.checksPassed_one',
    'fact.checksPassed_other', 'fact.checksSome', 'fact.checksSkipped_one',
    'fact.checksSkipped_other', 'fact.reviewClean',
    ...['missing', 'empty', 'elsewhere', 'unchecked', 'unreadable'].map((s) => `state.${s}`),
    ...[
      'missing', 'empty', 'in_repository', 'knowledge_note', 'pull_request',
      'storage_unavailable', 'unreadable', 'folder', 'noPreview',
    ].flatMap((note) => [`item.${note}.title`, `item.${note}.text`]),
  ];
  const phases: ResultPhase[] = ['waiting', 'working', 'done', 'stopped'];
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
    expect(isLongCapture(1440, 900)).toBe(false);
    expect(isLongCapture(null, 900)).toBe(false);
  });
});
