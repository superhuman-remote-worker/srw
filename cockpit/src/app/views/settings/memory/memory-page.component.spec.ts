import {afterEach, beforeAll, beforeEach, describe, expect, it, vi} from 'vitest';
import {CUSTOM_ELEMENTS_SCHEMA, signal, ɵresolveComponentResources} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {HttpErrorResponse} from '@angular/common/http';
import {RouterLink, provideRouter} from '@angular/router';
import {TranslocoPipe, TranslocoTestingModule} from '@jsverse/transloco';
import {MemoryPageComponent, lineText, memorySections} from './memory-page.component';
import {PersonalMemoryNote, PersonalMemoryService} from '../../../core/services/personal-memory.service';
import {SidebarService} from '../../../core/services/sidebar.service';

// The real catalogue, so this spec also proves the settings.memory.* keys
// exist: a missing key renders as the key itself.
import en from '../../../../assets/i18n/en.json';
import de from '../../../../assets/i18n/de-DE.json';

const CONTENT =
  '## About the user\n- Name: Alex (2026-11-01)\n\n' +
  '## How they want things done\n- Uses pnpm (2026-11-01)\n';

function note(over: Partial<PersonalMemoryNote> = {}): PersonalMemoryNote {
  return {
    available: true,
    reason: null,
    reason_text: null,
    paused: false,
    content: CONTENT,
    blob: 'blob1',
    used: {lines: 2, characters: CONTENT.length},
    limits: {lines: 200, characters: 20000, line_characters: 500},
    over_limits: false,
    updated_at: '2026-11-23T10:00:00Z',
    last_writer: 'agent',
    vault_url: 'https://git.example.test/srw/project-0a1b2c3d-knowledge',
    ...over,
  };
}

class FakeMemory {
  get = vi.fn().mockResolvedValue(note());
  edit = vi.fn();
  history = vi.fn().mockResolvedValue({page: 1, entries: []});
  version = vi.fn();
  restore = vi.fn();
  pause = vi.fn().mockResolvedValue({paused: true});
  deleteAll = vi.fn().mockResolvedValue(note({content: '', blob: null, used: {lines: 0, characters: 0}}));
  setProjectSwitch = vi.fn();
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

describe('MemoryPageComponent', () => {
  let memory: FakeMemory;

  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });

  beforeEach(async () => {
    memory = new FakeMemory();
    // The UI primitives' templates are external files, which this setup
    // resolves to empty strings; render them as plain custom elements (their
    // projected text stays) and drive the page through its methods.
    TestBed.overrideComponent(MemoryPageComponent, {
      set: {imports: [TranslocoPipe, RouterLink], schemas: [CUSTOM_ELEMENTS_SCHEMA]},
    });
    await ɵresolveComponentResources(() => Promise.resolve(''));
    await TestBed.configureTestingModule({
      imports: [
        MemoryPageComponent,
        TranslocoTestingModule.forRoot({
          langs: {en},
          translocoConfig: {availableLangs: ['en'], defaultLang: 'en'},
        }),
      ],
      providers: [
        provideRouter([]),
        {provide: PersonalMemoryService, useValue: memory},
        {provide: SidebarService, useValue: {collapsed: signal(false), expand: vi.fn()}},
      ],
    }).compileComponents();
  });

  afterEach(() => vi.restoreAllMocks());

  async function render() {
    const fixture = TestBed.createComponent(MemoryPageComponent);
    fixture.detectChanges();
    await fixture.whenStable();
    fixture.detectChanges();
    return fixture;
  }

  it('shows the note by heading, its size and where it lives', async () => {
    const fixture = await render();
    const text = fixture.nativeElement.textContent as string;
    expect(text).toContain('About the user');
    expect(text).toContain('- Uses pnpm (2026-11-01)');
    expect(text).toContain('2 of 200 lines');
    expect(text).toContain('memory/MEMORY.md');
    expect(text).toContain('administrators when they open one of your sessions');
    expect(text).not.toContain('settings.memory.');
  });

  it('adds a line as one operation on the version it shows', async () => {
    memory.edit.mockResolvedValue({...note(), result: 'Saved.', added: [], removed: []});
    const fixture = await render();
    const page = fixture.componentInstance;
    page.newText.set('Answers in German');
    page.newSection.set('About the user');
    await page.add();
    expect(memory.edit).toHaveBeenCalledWith(
      [{op: 'add', text: 'Answers in German', section: 'About the user'}],
      'blob1',
    );
    expect(page.newText()).toBe('');
  });

  it('says what a save changed in the page language, not the server text', async () => {
    memory.edit.mockResolvedValue({
      ...note({used: {lines: 3, characters: 90}}),
      result: 'Saved. Earlier versions stay in the history of the user\'s vault.',
      added: ['- Answers in German (2026-11-23)'],
      removed: ['- Uses pnpm (2026-11-01)'],
    });
    const fixture = await render();
    fixture.componentInstance.newText.set('Answers in German');
    await fixture.componentInstance.add();
    fixture.detectChanges();
    const text = fixture.nativeElement.textContent as string;
    expect(text).toContain('Saved. Your notes have 3 of 200 lines.');
    expect(text).toContain('Added:');
    expect(text).toContain('- Answers in German (2026-11-23)');
    expect(text).toContain('Removed:');
    expect(text).not.toContain("the user's vault");
  });

  it('replaces and removes a line by its full text', async () => {
    memory.edit.mockResolvedValue({...note(), result: 'Saved.', added: [], removed: []});
    const page = (await render()).componentInstance;
    page.startEdit('- Uses pnpm (2026-11-01)');
    expect(page.editText()).toBe('Uses pnpm');
    page.editText.set('Uses npm');
    await page.saveEdit('- Uses pnpm (2026-11-01)');
    await page.remove('- Name: Alex (2026-11-01)');
    expect(memory.edit.mock.calls.map((c) => c[0])).toEqual([
      [{op: 'replace', line: '- Uses pnpm (2026-11-01)', text: 'Uses npm'}],
      [{op: 'remove', line: '- Name: Alex (2026-11-01)'}],
    ]);
  });

  it('shows the conflict text and the current note when the note moved', async () => {
    const current = note({content: CONTENT + '- From a session (2026-11-23)\n', blob: 'blob2'});
    memory.edit.mockRejectedValue(
      new HttpErrorResponse({status: 409, error: {detail: {code: 'stale', note: current}}}),
    );
    const fixture = await render();
    const page = fixture.componentInstance;
    page.newText.set('Mine');
    await page.add();
    fixture.detectChanges();
    expect(page.conflict()).toBe(true);
    expect(page.note()?.blob).toBe('blob2');
    expect(page.newText()).toBe('Mine', 'the typed text is kept');
    expect(fixture.nativeElement.textContent).toContain('Your notes changed while you were editing.');
  });

  it('names the reason when memory is unavailable and offers the write-back', async () => {
    memory.get.mockResolvedValue(note({available: false, reason: 'file_missing'}));
    memory.restore.mockResolvedValue(note());
    vi.spyOn(window, 'confirm').mockReturnValue(true);
    const fixture = await render();
    const text = fixture.nativeElement.textContent as string;
    expect(text).toContain('Memory is not available: the memory file is missing from your vault.');
    expect(fixture.componentInstance.canWriteBack()).toBe(true);
    await fixture.componentInstance.restore(null);
    expect(memory.restore).toHaveBeenCalledWith(null);
  });

  it('pauses and says what pausing does', async () => {
    const fixture = await render();
    await fixture.componentInstance.setPaused(true);
    fixture.detectChanges();
    expect(memory.pause).toHaveBeenCalledWith(true);
    expect(fixture.nativeElement.textContent).toContain('Memory is paused.');
  });

  it('labels history entries by who changed the note', async () => {
    memory.history.mockResolvedValue({
      page: 1,
      entries: [
        {commit: 'c3', at: null, writer: null, action: null, session_id: null, seq: null, outside: true},
        {commit: 'c2', at: null, writer: 'agent', action: 'add', session_id: 't1', seq: 4, outside: false},
        {commit: 'c1', at: null, writer: 'user', action: 'add', session_id: null, seq: null, outside: false},
      ],
    });
    const fixture = await render();
    await fixture.componentInstance.loadHistory(1);
    fixture.detectChanges();
    const text = fixture.nativeElement.textContent as string;
    expect(text).toContain('Changed outside SRW');
    expect(text).toContain('A session');
    expect(text).toContain('You');
    expect(text).toContain('added a line');
    expect(text).not.toContain('settings.memory.action');
    expect(fixture.componentInstance.actionKey('review_merge')).toBe('settings.memory.action.edit');
  });

  it('deletes all only after the confirmation', async () => {
    const confirm = vi.spyOn(window, 'confirm').mockReturnValue(false);
    const page = (await render()).componentInstance;
    await page.deleteAll();
    expect(memory.deleteAll).not.toHaveBeenCalled();
    confirm.mockReturnValue(true);
    await page.deleteAll();
    expect(memory.deleteAll).toHaveBeenCalled();
    expect(page.note()?.content).toBe('');
  });
});

describe('the memory strings', () => {
  it('exist in both locales with the same keys', () => {
    const keys = (value: unknown, prefix = ''): string[] =>
      typeof value === 'object' && value !== null
        ? Object.entries(value).flatMap(([k, v]) => keys(v, `${prefix}${k}.`))
        : [prefix];
    expect(keys((de as any).settings.memory)).toEqual(keys((en as any).settings.memory));
    for (const action of ['add', 'replace', 'remove', 'edit', 'clear', 'restore']) {
      expect((en as any).settings.memory.action[action]).toBeTruthy();
    }
    expect((de as any).chat.personalMemoryOff).toBeTruthy();
    expect((de as any).projectDetail.settings.personalMemory).toBeTruthy();
  });
});
