import {afterEach, beforeAll, beforeEach, describe, expect, it, vi} from 'vitest';
import {CUSTOM_ELEMENTS_SCHEMA, signal, ɵresolveComponentResources} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {TranslocoPipe, TranslocoTestingModule} from '@jsverse/transloco';
import {MemoryPageComponent} from './memory-page.component';
import {PersonalMemoryNote, PersonalMemoryService} from '../../../core/services/personal-memory.service';
import {SidebarService} from '../../../core/services/sidebar.service';

// The real catalogue, so this spec also proves the settings.memory.* keys
// exist: a missing key renders as the key itself.
import en from '../../../../assets/i18n/en.json';
import de from '../../../../assets/i18n/de-DE.json';

/**
 * What only a person's own note has. Reading, editing and the history are the
 * shared editor's (views/memories/memory-note.component.spec.ts); it hands
 * this page the note it read (`note`).
 */
const CONTENT = '## About the user\n- Name: Alex (2026-11-01)\n';

function note(over: Partial<PersonalMemoryNote> = {}): PersonalMemoryNote {
  return {
    available: true, reason: null, reason_text: null, paused: false, content: CONTENT, blob: 'blob1',
    used: {lines: 1, characters: CONTENT.length}, limits: {lines: 200, characters: 20000, line_characters: 500},
    over_limits: false, updated_at: '2026-11-23T10:00:00Z', last_writer: 'agent',
    vault_url: 'https://git.example.test/srw/project-0a1b2c3d-knowledge',
    ...over,
  };
}

describe('MemoryPageComponent', () => {
  const memory = {
    pause: vi.fn(),
    deleteAll: vi.fn(),
  };

  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });

  beforeEach(async () => {
    memory.pause.mockReset().mockResolvedValue({paused: true});
    memory.deleteAll.mockReset().mockResolvedValue(note({content: '', blob: null}));
    // The parts render as plain custom elements (their projected text stays);
    // the page is driven through its methods.
    TestBed.overrideComponent(MemoryPageComponent, {
      set: {imports: [TranslocoPipe], schemas: [CUSTOM_ELEMENTS_SCHEMA]},
    });
    await TestBed.configureTestingModule({
      imports: [
        MemoryPageComponent,
        TranslocoTestingModule.forRoot({
          langs: {en}, translocoConfig: {availableLangs: ['en'], defaultLang: 'en'},
        }),
      ],
      providers: [
        {provide: PersonalMemoryService, useValue: memory},
        {provide: SidebarService, useValue: {collapsed: signal(false), expand: vi.fn()}},
      ],
    }).compileComponents();
  });
  afterEach(() => vi.restoreAllMocks());

  function render(shown = note()) {
    const fixture = TestBed.createComponent(MemoryPageComponent);
    fixture.componentInstance.note.set(shown);
    fixture.detectChanges();
    return {fixture, page: fixture.componentInstance, text: () => fixture.nativeElement.textContent as string};
  }

  it('says where the note lives and who else reads it, and hands the text to the shared editor', () => {
    const {fixture, page, text} = render();
    expect(text()).toContain('memory/MEMORY.md');
    expect(text()).toContain('administrators when they open one of your sessions');
    expect(text()).not.toContain('settings.memory.');
    expect(fixture.nativeElement.querySelector('app-memory-note')).toBeTruthy();
    expect(page.memory).toBe(memory);
    expect(fixture.nativeElement.querySelector('a[target=_blank]')?.getAttribute('href')).toContain('project-0a1b2c3d');
  });

  it('pauses and says what pausing does', async () => {
    const {fixture, page, text} = render();
    await page.setPaused(true);
    fixture.detectChanges();
    expect(memory.pause).toHaveBeenCalledWith(true);
    expect(text()).toContain('Memory is paused.');
    expect(page.busy()).toBe(false);
  });

  it('shows a refused pause with the failures of the text', async () => {
    memory.pause.mockRejectedValue(new Error('offline'));
    const {page} = render();
    await page.setPaused(true);
    expect(page.error()).toContain('offline');
    expect(page.note()?.paused).toBe(false);
  });

  it('deletes all only after the confirmation', async () => {
    const confirm = vi.spyOn(window, 'confirm').mockReturnValue(false);
    const {page} = render();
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
