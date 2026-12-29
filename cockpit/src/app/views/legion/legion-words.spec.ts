import {describe, expect, it} from 'vitest';
import en from '../../../assets/i18n/en.json';
import de from '../../../assets/i18n/de-DE.json';
import fixture from '../../core/models/fixtures/legion.json';
import type {LegionCentury, LegionRead, LegionUnit} from '../../core/models/legion.model';
import {
  DETAIL_WORDS,
  agoPhrase,
  cardMeta,
  clockPhrase,
  detailWords,
  dotLabel,
  legendEntries,
  legionSummary,
  modelPaint,
  modelWords,
  officerCard,
  type Translate,
  unitCard,
} from './legion-words';

const READ = fixture as unknown as LegionRead;
const NOW = READ.generated_at;

/** transloco's lookup and `{{x}}` interpolation over a locale file. */
function translator(locale: object): Translate {
  return (key, params = {}) => {
    const value = key.split('.').reduce<unknown>((node, part) => (node as Record<string, unknown> | undefined)?.[part], locale);
    if (typeof value !== 'string') return key;
    return value.replace(/{{\s*(\w+)\s*}}/g, (_, name: string) => String(params[name] ?? ''));
  };
}

const t = translator(en);

function century(name: string): LegionCentury {
  return READ.centuries.find((c) => c.project_name === name)!;
}

function unitById(id: string): LegionUnit {
  for (const c of READ.centuries) {
    const found = c.units.find((u) => u.id === id);
    if (found) return found;
  }
  throw new Error(id);
}

describe('the detail codes', () => {
  // The codes of task 5's "Detail codes as built" table.
  const BUILT: Record<string, string[]> = {
    job: ['processing', 'reviewing', 'waiting_subjob', 'pending_review', 'sudo', 'workspace_held',
      'waiting_for_reply', 'queued', 'system_pause', 'held', 'archived'],
    automation: ['scheduled', 'listening', 'event', 'off'],
    session: ['approval', 'question', 'sudo_approval', 'parked', 'working', 'queued_input', 'resting', 'approval_expired'],
    officer: ['awake', 'asleep', 'held'],
  };

  it.each(Object.entries(BUILT))('names every %s code the server sends, with words in both locales', (kind, codes) => {
    for (const code of codes) {
      const entry = DETAIL_WORDS.find((w) => w.kind === kind && w.code === code);
      expect(entry, `${kind}.${code}`).toBeDefined();
      expect(entry!.key).toBe(`legion.detail.${kind}.${code}`);
      for (const locale of [en, de]) {
        expect(translator(locale)(entry!.key)).not.toBe(entry!.key);
        if (entry!.bareKey) expect(translator(locale)(entry!.bareKey)).not.toBe(entry!.bareKey);
      }
    }
  });

  it('covers every detail code in the committed fixture', () => {
    for (const c of READ.centuries) {
      const items: Array<[string, string]> = [
        ...(c.officer ? [['officer', c.officer.detail] as [string, string]] : []),
        ...c.units.map((u) => [u.kind, u.detail] as [string, string]),
      ];
      for (const [kind, code] of items) {
        const known = DETAIL_WORDS.some((w) => w.kind === kind && w.code === code)
          || (kind === 'automation' && DETAIL_WORDS.some((w) => w.kind === 'job' && w.code === code));
        expect(known, `${kind}.${code}`).toBe(true);
      }
    }
  });

  it('shows the wire state word for a code it does not know', () => {
    const item = {state: 'waiting', detail: 'something_new', since: null};
    expect(detailWords('job', item, NOW, t, 'en')).toBe('waiting for you');
    expect(detailWords('session', {...item, state: 'standing_by'}, NOW, t, 'en')).toBe('standing by');
  });
});

describe('the words', () => {
  it('says how long ago, from the read\'s own clock', () => {
    expect(agoPhrase('2026-12-03T07:59:40Z', NOW, t)).toBe('just now');
    expect(agoPhrase('2026-12-03T07:38:00Z', NOW, t)).toBe('22 min ago');
    expect(agoPhrase('2026-12-03T05:00:00Z', NOW, t)).toBe('3 h ago');
    expect(agoPhrase('2026-12-02T06:00:00Z', NOW, t)).toBe('1 day ago');
    expect(agoPhrase('2026-11-30T06:00:00Z', NOW, t)).toBe('3 days ago');
  });

  it('says a clock time in 24 hours, with the weekday or the date further out', () => {
    const local = (iso: string, opts: Intl.DateTimeFormatOptions) => new Date(iso).toLocaleString('en', opts);
    const time = (iso: string) => local(iso, {hour: '2-digit', minute: '2-digit', hour12: false});
    // The same local day as the read: the time alone.
    expect(clockPhrase('2026-12-03T08:30:00Z', '2026-12-03T08:00:00Z', 'en')).toBe(time('2026-12-03T08:30:00Z'));
    const fourDays = '2026-12-07T06:00:00Z';
    expect(clockPhrase(fourDays, NOW, 'en')).toBe(`${local(fourDays, {weekday: 'short'})} ${time(fourDays)}`);
    expect(clockPhrase('2026-12-24T06:00:00Z', NOW, 'en')).toContain(local('2026-12-24T06:00:00Z', {month: 'short'}));
  });

  it('words a job card: title, kind and model, state', () => {
    const card = unitCard(unitById('00000003-0000-4000-8000-000000000001'), READ, t, 'en');
    expect(card).toEqual({
      title: 'Fix flaky shard timing',
      kind: 'Job',
      model: 'DeepSeek V4.1 Flash',
      words: 'working, started 22 min ago',
      notes: [],
    });
    expect(cardMeta(card, t)).toBe('Job · DeepSeek V4.1 Flash');
    expect(dotLabel(card, 'Platform', t)).toBe(
      'Fix flaky shard timing: Job, DeepSeek V4.1 Flash, working, started 22 min ago. In Platform.',
    );
  });

  it('prefixes an automation\'s live run and adds its workspace line', () => {
    const card = unitCard(unitById('00000004-0000-4000-8000-000000000001'), READ, t, 'en');
    expect(card.words).toBe('running: working, started 9 min ago');
    expect(card.notes).toEqual(['workspace being put to sleep']);
  });

  it('adds an automation\'s last refusal under the words', () => {
    const card = unitCard(unitById('00000004-0000-4000-8000-000000000004'), READ, t, 'en');
    expect(card.words).toBe('waits for an event');
    expect(card.model).toBe('model not known');
    expect(card.notes).toEqual(['Refused: the expert no longer exists']);
  });

  it('does not repeat a held workspace on a job whose words already say it', () => {
    const card = unitCard(unitById('00000003-0000-4000-8000-000000000003'), READ, t, 'en');
    expect(card.words).toBe('its workspace could not be started; continue the job to try again');
    expect(card.notes).toEqual([]);
    const session = unitCard(unitById('00000005-0000-4000-8000-000000000008'), READ, t, 'en');
    expect(session.notes).toEqual(['workspace needs attention']);
  });

  it('says that the storage of a workspace is gone or was replaced, also on a held job', () => {
    const job = unitById('00000003-0000-4000-8000-000000000003');
    const session = unitById('00000005-0000-4000-8000-000000000008');
    const notes = (unit: LegionUnit, workspace: 'volume_missing' | 'volume_replaced') =>
      unitCard({...unit, workspace} as LegionUnit, READ, t, 'en').notes;
    for (const unit of [job, session]) {
      expect(notes(unit, 'volume_missing')).toEqual(['storage of the workspace is gone']);
      expect(notes(unit, 'volume_replaced')).toEqual(['storage of the workspace was replaced']);
    }
  });

  it('falls back to bare words when a time is missing', () => {
    const card = unitCard(unitById('00000005-0000-4000-8000-000000000003'), READ, t, 'en');
    expect(card.words).toBe('your message is about to start');
    const working = {...unitById('00000005-0000-4000-8000-000000000008'), since: null};
    expect(unitCard(working, READ, t, 'en').words).toBe('working');
    const ops = century('Ops');
    expect(officerCard(ops.officer!, ops, READ, t, 'en').words).toBe('on hold');
  });

  it('words an officer card from its post', () => {
    const research = century('Research');
    const card = officerCard(research.officer!, research, READ, t, 'en');
    expect(card.title).toBe('Officer of Research');
    expect(cardMeta(card, t)).toBe('Claude Opus 5.5');
    expect(card.words).toMatch(/^asleep, next wake /);
    expect(dotLabel(card, 'Research', t)).toMatch(/^Officer of Research: Claude Opus 5\.5, asleep, next wake /);
  });

  it('names an untitled unit by its kind', () => {
    const card = unitCard({...unitById('00000005-0000-4000-8000-000000000007'), title: null}, READ, t, 'en');
    expect(card.title).toBe('Untitled session');
  });
});

describe('models', () => {
  it('names a catalogue miss with the stale wording and a known model by its label', () => {
    expect(modelWords('claude-opus-4-1', READ, t)).toBe('claude-opus-4-1 — no longer in the catalog');
    expect(modelWords('gpt-6.2', READ, t)).toBe('GPT-6.2');
    expect(modelWords(null, READ, t)).toBe('model not known');
  });

  it('takes the stale wording from the wire flag, never from the label', () => {
    // A catalogue row labelled with its own id, maker unknown, is still in the catalogue.
    const local: LegionRead = {
      ...READ,
      models: {
        'my-finetune': {label: 'my-finetune', maker: null, color: {custom: null, default: 'violet'}, in_catalog: true},
        'renamed-model': {label: 'Renamed', maker: 'openai', color: {custom: null, default: 'grey'}, in_catalog: false},
      },
    };
    expect(modelWords('my-finetune', local, t)).toBe('my-finetune');
    expect(modelWords('renamed-model', local, t)).toBe('renamed-model — no longer in the catalog');
  });

  it('paints the admin\'s hex as it is, a key through its token, no model as none', () => {
    expect(modelPaint('deepseek-v4.1-flash', READ)).toBe('#3b82f6');
    expect(modelPaint('gpt-6.2', READ)).toBe('var(--model-teal)');
    expect(modelPaint(null, READ)).toBe('var(--model-none)');
    expect(modelPaint('absent', READ)).toBe('var(--model-none)');
  });

  it('lists the models in the read for the legend, sorted, with "model not known" last', () => {
    const entries = legendEntries(READ, t);
    expect(entries.map((e) => e.label)).toEqual([
      'Claude Opus 5.5',
      'claude-opus-4-1 — no longer in the catalog',
      'DeepSeek V4.1 Flash',
      'GPT-6.2',
      'Muse Spark 1.3',
      'model not known',
    ]);
    expect(entries.find((e) => e.id === 'claude-opus-5-5')?.maker).toBe('Anthropic');
    expect(entries.find((e) => e.id === 'claude-opus-4-1')?.maker).toBeNull();
    expect(entries.at(-1)?.paint).toBe('var(--model-none)');
  });
});

describe('the hidden summary', () => {
  it('counts frames, units and the ringed ones', () => {
    expect(legionSummary(READ, t)).toBe('Legion: 6 projects, 40 units, 15 working or waiting for you.');
    const one = {...READ, projects_total: 1, totals: {...READ.totals, units: 1, working: 1, waiting: 0}};
    expect(legionSummary(one, t)).toBe('Legion: 1 project, 1 unit, 1 working or waiting for you.');
  });
});
