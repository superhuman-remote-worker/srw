import {afterEach, beforeAll, describe, expect, it, vi} from 'vitest';
import {CUSTOM_ELEMENTS_SCHEMA, signal, ɵresolveComponentResources} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {HttpErrorResponse} from '@angular/common/http';
import {RouterLink, provideRouter} from '@angular/router';
import {TranslocoPipe, TranslocoTestingModule} from '@jsverse/transloco';
import {MemoryNote} from '../../core/services/personal-memory.service';
import {MemoryNoteComponent, lineText, memoryReasonKey, memorySections} from './memory-note.component';
import en from '../../../assets/i18n/en.json';
import de from '../../../assets/i18n/de-DE.json';

const CONTENT =
  '## About the user\n- Name: Alex (2026-11-01)\n\n' +
  '## How they want things done\n- Uses pnpm (2026-11-01)\n';
const ANNA = '## How to work\n- Answers in one paragraph (2026-12-27)\n';

function note(over: Partial<MemoryNote> = {}): MemoryNote {
  return {
    available: true, reason: null, reason_text: null, content: CONTENT, blob: 'blob1',
    used: {lines: 2, characters: CONTENT.length}, limits: {lines: 200, characters: 20000, line_characters: 500},
    over_limits: false, updated_at: '2026-11-23T10:00:00Z', last_writer: 'agent', vault_url: null,
    ...over,
  };
}

function source(first = note()) {
  return {
    get: vi.fn().mockResolvedValue(first),
    edit: vi.fn().mockResolvedValue({...first, result: 'Saved.', added: [], removed: []}),
    history: vi.fn().mockResolvedValue({page: 1, entries: []}),
    version: vi.fn(),
    restore: vi.fn().mockResolvedValue(first),
  };
}

async function render(from = source(), options: {name?: string | null; editable?: boolean} = {}) {
  TestBed.overrideComponent(MemoryNoteComponent, {
    set: {imports: [TranslocoPipe, RouterLink], schemas: [CUSTOM_ELEMENTS_SCHEMA]},
  });
  await TestBed.configureTestingModule({
    imports: [MemoryNoteComponent, TranslocoTestingModule.forRoot({
      langs: {en}, translocoConfig: {availableLangs: ['en'], defaultLang: 'en'},
    })],
    providers: [provideRouter([])],
  }).compileComponents();
  const fixture = TestBed.createComponent(MemoryNoteComponent);
  const page = fixture.componentInstance;
  // Signal inputs cannot be bound in this pipeline.
  const current = signal(from);
  Object.assign(page, {source: current, name: signal(options.name ?? null), editable: signal(options.editable ?? true)});
  const settle = async () => {
    fixture.detectChanges();
    await fixture.whenStable();
    fixture.detectChanges();
  };
  await settle();
  return {fixture, page, from, current, settle, host: fixture.nativeElement as HTMLElement,
    text: () => (fixture.nativeElement as HTMLElement).textContent ?? ''};
}

describe('memorySections and lineText', () => {
  it('groups lines under their headings and drops empty headings', () => {
    expect(memorySections(CONTENT + '\n## Where things are\n')).toEqual([
      {heading: 'About the user', lines: ['- Name: Alex (2026-11-01)']},
      {heading: 'How they want things done', lines: ['- Uses pnpm (2026-11-01)']},
    ]);
    expect(memorySections('- loose line\n')).toEqual([{heading: null, lines: ['- loose line']}]);
    expect(memorySections('')).toEqual([]);
  });

  it('gives the fact without bullet or date for editing', () => {
    expect(lineText('- Uses pnpm (2026-11-01)')).toBe('Uses pnpm');
  });
});

describe('MemoryNoteComponent', () => {
  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });
  afterEach(() => {
    vi.restoreAllMocks();
    TestBed.resetTestingModule();
  });

  it("shows a person's own note by heading, with its size", async () => {
    const {text} = await render();
    expect(text()).toContain('Your note');
    expect(text()).toContain('About the user');
    expect(text()).toContain('- Uses pnpm (2026-11-01)');
    expect(text()).toContain('2 of 200 lines');
    expect(text()).not.toMatch(/settings\.memory\.|projectMemories\./);
  });

  it('adds a line as one operation on the version it shows', async () => {
    const {page, from} = await render();
    expect(page.newSection()).toBe('How they want things done');
    page.newText.set('Answers in German');
    page.newSection.set('About the user');
    await page.add();
    expect(from.edit).toHaveBeenCalledWith(
      [{op: 'add', text: 'Answers in German', section: 'About the user'}], 'blob1');
    expect(page.newText()).toBe('');
  });

  it('says what a save changed in the page language, not the server text', async () => {
    const {page, from, settle, text} = await render();
    from.edit.mockResolvedValue({
      ...note({used: {lines: 3, characters: 90}}),
      result: "Saved. Earlier versions stay in the history of the user's vault.",
      added: ['- Answers in German (2026-11-23)'],
      removed: ['- Uses pnpm (2026-11-01)'],
    });
    page.newText.set('Answers in German');
    await page.add();
    await settle();
    expect(text()).toContain('Saved. Your notes have 3 of 200 lines.');
    expect(text()).toContain('Added:');
    expect(text()).toContain('- Answers in German (2026-11-23)');
    expect(text()).toContain('Removed:');
    expect(text()).not.toContain("the user's vault");
  });

  it('replaces and removes a line by its full text', async () => {
    const {page, from} = await render();
    page.startEdit('- Uses pnpm (2026-11-01)');
    expect(page.editText()).toBe('Uses pnpm');
    page.editText.set('Uses npm');
    await page.saveEdit('- Uses pnpm (2026-11-01)');
    await page.remove('- Name: Alex (2026-11-01)');
    expect(from.edit.mock.calls.map((c) => c[0])).toEqual([
      [{op: 'replace', line: '- Uses pnpm (2026-11-01)', text: 'Uses npm'}],
      [{op: 'remove', line: '- Name: Alex (2026-11-01)'}],
    ]);
  });

  it('shows the conflict text and the current note when the note moved', async () => {
    const {page, from, settle, text} = await render();
    const current = note({content: CONTENT + '- From a session (2026-11-23)\n', blob: 'blob2'});
    from.edit.mockRejectedValue(
      new HttpErrorResponse({status: 409, error: {detail: {code: 'stale', note: current}}}));
    page.newText.set('Mine');
    await page.add();
    await settle();
    expect(page.conflict()).toBe(true);
    expect(page.note()?.blob).toBe('blob2');
    expect(page.newText()).toBe('Mine');
    expect(text()).toContain('Your notes changed while you were editing.');
  });

  it('names the reason when the note is unavailable and offers the write-back', async () => {
    vi.spyOn(window, 'confirm').mockReturnValue(true);
    const {page, from, text} = await render(source(note({available: false, reason: 'file_missing'})));
    expect(text()).toContain('Memory is not available: the memory file is missing from your vault.');
    expect(page.canWriteBack()).toBe(true);
    await page.restore(null);
    expect(from.restore).toHaveBeenCalledWith(null);
  });

  it('labels history entries by who changed the note, and follows a save', async () => {
    const from = source();
    from.history.mockResolvedValue({
      page: 1,
      entries: [
        {commit: 'c3', at: null, writer: null, action: null, session_id: null, seq: null, outside: true},
        {commit: 'c2', at: null, writer: 'agent', action: 'add', session_id: 't1', seq: 4, outside: false},
        {commit: 'c1', at: null, writer: 'user', action: 'add', session_id: null, seq: null, outside: false},
      ],
    });
    const {page, settle, text} = await render(from);
    expect(from.history).not.toHaveBeenCalled();
    await page.loadHistory(1);
    await settle();
    expect(text()).toContain('Changed outside SRW');
    expect(text()).toContain('A session');
    expect(text()).toContain('You');
    expect(text()).toContain('added a line');
    expect(text()).not.toContain('settings.memory.action');
    expect(page.actionKey('review_merge')).toBe('settings.memory.action.edit');
    from.edit.mockResolvedValue({...note({blob: 'blob2'}), result: '', added: [], removed: []});
    await page.remove('- Uses pnpm (2026-11-01)');
    await settle();
    expect(from.history).toHaveBeenCalledTimes(2);
  });

  it('shows a failed read as a failure, never as an empty note', async () => {
    const from = source();
    from.get.mockRejectedValue(new HttpErrorResponse({status: 404, error: {detail: 'No such memory in this project.'}}));
    const {host, text} = await render(from);
    expect(host.querySelector('[role=alert]')?.textContent).toContain('No such memory in this project.');
    expect(text()).not.toContain(en.settings.memory.empty);
  });

  describe("a project's memory", () => {
    const anna = () => source(note({content: ANNA, used: {lines: 1, characters: ANNA.length}}));

    it('speaks of the memory by its name, and never of "your" notes or vault', async () => {
      const from = anna();
      from.history.mockResolvedValue({
        page: 1,
        entries: [
          {commit: 'c2', at: null, writer: 'agent', action: 'add', session_id: null, job_id: 'job-1', seq: 1, outside: false},
          {commit: 'c1', at: null, writer: 'user', action: 'add', session_id: null, job_id: null, seq: null, outside: false},
        ],
      });
      const {page, settle, host, text} = await render(from, {name: 'Anna'});
      await page.loadHistory(1);
      await page.remove('- Answers in one paragraph (2026-12-27)');
      await settle();
      expect(text()).toContain('What Anna remembers');
      expect(text()).toContain('An agent');
      expect(text()).toContain('A person');
      expect(host.querySelector('a[href="/jobs/job-1"]')).toBeTruthy();
      expect(text()).not.toMatch(/\byour?\b|settings\.memory\.|projectMemories\./i);
    });

    it('files a new line under the headings of these files', async () => {
      const {page, from} = await render(anna(), {name: 'Anna'});
      expect(page.headings()).toEqual(['How to work', 'Handled work', 'Open work', 'References']);
      page.newText.set('Sent the offer');
      await page.add();
      expect(from.edit).toHaveBeenCalledWith([{op: 'add', text: 'Sent the offer', section: 'Handled work'}], 'blob1');
    });

    it('offers a reader nothing to change, and changes nothing', async () => {
      const {page, from, settle, host} = await render(anna(), {name: 'Anna', editable: false});
      from.history.mockResolvedValue({page: 1, entries: [
        {commit: 'c1', at: null, writer: 'agent', action: 'add', session_id: null, seq: 1, outside: false},
      ]});
      await page.loadHistory(1);
      await settle();
      const buttons = [...host.querySelectorAll('app-button')].map((b) => b.textContent?.trim());
      expect(buttons).toEqual(['View']);
      expect(host.querySelector('app-input')).toBeNull();
      await page.remove('- Answers in one paragraph (2026-12-27)');
      await page.restore('c1');
      expect(from.edit).not.toHaveBeenCalled();
      expect(from.restore).not.toHaveBeenCalled();
    });

    it('forgets everything of one memory when another is opened, and drops its late answer', async () => {
      const slow = source();
      let answer!: (n: MemoryNote) => void;
      slow.get.mockReturnValue(new Promise((resolve) => { answer = resolve; }));
      const {page, current, settle, text} = await render(slow, {name: 'Anna'});
      page.newText.set('typed for the first one');
      const ben = source(note({content: '## Open work\n- Call back (2026-12-27)\n', blob: 'ben'}));
      current.set(ben);
      await settle();
      answer(note({content: ANNA}));
      await settle();
      expect(page.note()?.blob).toBe('ben');
      expect(page.newText()).toBe('');
      expect(text()).toContain('Call back');
      expect(text()).not.toContain('one paragraph');
    });
  });

  it('has words for every reason, in both languages', () => {
    for (const [own, reasons] of [
      [true, ['switched_off', 'no_personal_project', 'other_members', 'shared_default_project', 'no_vault',
        'legacy_vault', 'foreign_vault', 'file_missing', 'file_unreadable']],
      [false, ['no_vault', 'legacy_vault', 'foreign_vault', 'file_missing', 'file_unreadable', 'deleted', 'a_later_one']],
    ] as const) {
      for (const reason of reasons) {
        for (const catalogue of [en, de]) {
          const text = memoryReasonKey(reason, own).split('.')
            .reduce<unknown>((node, key) => (node as Record<string, unknown>)?.[key], catalogue);
          expect(typeof text, `${own} ${reason}`).toBe('string');
        }
      }
    }
  });
});
