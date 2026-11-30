import {ɵresolveComponentResources} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {TranslocoTestingModule} from '@jsverse/transloco';
import {afterEach, beforeAll, describe, expect, it, vi} from 'vitest';
import en from '../../../assets/i18n/en.json';
import type {SkillFile} from './skill-editor.util';
import {SkillFilesEditorComponent} from './skill-files-editor.component';

const FILES: SkillFile[] = [
  {path: 'SKILL.md', content: '---\nname: x\ndescription: y\n---\nBody'},
  {path: 'references/a.md', content: 'A'},
];

/**
 * Mounted, because the add-file input replaced a `window.prompt()` and the
 * point is what the person sees. Signal inputs cannot be bound in this
 * pipeline (no ngtsc for vitest), so `disabled` is replaced before the first
 * change detection; `files` is a model() and is seeded with `.set()`.
 */
function mount(files: SkillFile[] = FILES, opts: {disabled?: boolean} = {}) {
  TestBed.configureTestingModule({
    imports: [
      SkillFilesEditorComponent,
      TranslocoTestingModule.forRoot({
        langs: {en},
        translocoConfig: {availableLangs: ['en'], defaultLang: 'en'},
        preloadLangs: true,
      }),
    ],
  });
  const fixture = TestBed.createComponent(SkillFilesEditorComponent);
  const editor = fixture.componentInstance;
  if (opts.disabled) Object.defineProperty(editor, 'disabled', {value: () => true});
  editor.files.set(structuredClone(files));
  const emitted: SkillFile[][] = [];
  editor.files.subscribe((value) => emitted.push(value));
  fixture.detectChanges();
  const el = fixture.nativeElement as HTMLElement;
  return {fixture, editor, el, emitted};
}

describe('SkillFilesEditorComponent', () => {
  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });

  afterEach(() => {
    TestBed.resetTestingModule();
    vi.restoreAllMocks();
  });

  it('shows a tab per file and edits the selected one', () => {
    const {fixture, editor, el, emitted} = mount();
    const tabs = Array.from(el.querySelectorAll('.file-tab')).map((t) => t.textContent?.trim());
    expect(tabs).toEqual(['SKILL.md', 'references/a.md']);
    expect(editor.currentPath()).toBe('SKILL.md');

    (el.querySelectorAll('.file-tab')[1] as HTMLButtonElement).click();
    fixture.detectChanges();
    expect(editor.currentContent()).toBe('A');
    expect(el.querySelectorAll('.file-tab')[1].getAttribute('aria-pressed')).toBe('true');

    editor.setContent('B');
    expect(emitted.at(-1)).toEqual([FILES[0], {path: 'references/a.md', content: 'B'}]);
  });

  it('adds a file through an inline input — never window.prompt()', () => {
    const prompt = vi.spyOn(window, 'prompt');
    const {fixture, editor, el, emitted} = mount();
    expect(el.querySelector('.new-file')).toBeNull();

    editor.startAdd();
    fixture.detectChanges();
    expect(el.querySelector('.new-file')).not.toBeNull();
    expect(el.querySelector('.add-file')).toBeNull(); // the input replaces the button while open

    editor.newPath.set('scripts/run.sh');
    expect(editor.canConfirm()).toBe(true);
    editor.confirmAdd();
    fixture.detectChanges();

    expect(emitted.at(-1)!.map((f) => f.path)).toEqual(['SKILL.md', 'references/a.md', 'scripts/run.sh']);
    expect(editor.currentPath()).toBe('scripts/run.sh');
    expect(editor.adding()).toBe(false);
    expect(el.querySelector('.new-file')).toBeNull();
    expect(prompt).not.toHaveBeenCalled();
  });

  it('Enter confirms and Escape cancels from the path input', () => {
    const {fixture, editor, el} = mount();
    editor.startAdd();
    fixture.detectChanges();
    editor.newPath.set('notes.md');
    const input = el.querySelector('.new-file app-input') as HTMLElement;
    const enter = new KeyboardEvent('keydown', {key: 'Enter', cancelable: true});
    input.dispatchEvent(enter);
    expect(enter.defaultPrevented).toBe(true); // never submits a surrounding form
    expect(editor.files().map((f) => f.path)).toContain('notes.md');

    editor.startAdd();
    fixture.detectChanges();
    editor.newPath.set('other.md');
    (el.querySelector('.new-file app-input') as HTMLElement).dispatchEvent(
      new KeyboardEvent('keydown', {key: 'Escape'}),
    );
    expect(editor.adding()).toBe(false);
    expect(editor.files().map((f) => f.path)).not.toContain('other.md');
  });

  it('refuses a path that is taken or not a relative path, and says why', () => {
    const {fixture, editor, el} = mount();
    editor.startAdd();
    editor.newPath.set('references/a.md');
    fixture.detectChanges();
    expect(editor.pathError()).toBe('skills.filePathTaken');
    expect(el.querySelector('.path-error')?.textContent?.trim()).toBe(en.skills.filePathTaken);
    editor.confirmAdd();
    expect(editor.files()).toHaveLength(2);

    for (const bad of ['/etc/passwd', '../x.md', 'a//b.md', 'dir/', 'a\\b.md', ' lead.md']) {
      editor.newPath.set(bad);
      expect(editor.pathError(), bad).toBe('skills.filePathInvalid');
      expect(editor.canConfirm(), bad).toBe(false);
    }
    editor.newPath.set('');
    expect(editor.pathError()).toBeNull();
    expect(editor.canConfirm()).toBe(false);
  });

  it('SKILL.md cannot be removed; another file can', () => {
    const {fixture, editor, el, emitted} = mount();
    expect(editor.canRemoveCurrent()).toBe(false);
    expect(el.querySelector('.file-remove')).toBeNull();
    editor.removeCurrent();
    expect(emitted).toHaveLength(0);

    editor.select(1);
    fixture.detectChanges();
    expect(el.querySelector('.file-remove')).not.toBeNull();
    editor.removeCurrent();
    expect(emitted.at(-1)).toEqual([FILES[0]]);
    expect(editor.currentPath()).toBe('SKILL.md');
  });

  it('keeps the selected tab in range when the host shrinks the list', () => {
    const {editor} = mount();
    editor.select(1);
    editor.files.set([FILES[0]]);
    expect(editor.selectedIndex()).toBe(0);
    expect(editor.currentPath()).toBe('SKILL.md');
  });

  it('read-only: no add and no remove control', () => {
    const {fixture, editor, el} = mount(FILES, {disabled: true});
    expect(el.querySelector('.add-file')).toBeNull();
    editor.select(1);
    fixture.detectChanges();
    expect(editor.canRemoveCurrent()).toBe(true);
    expect(el.querySelector('.file-remove')).toBeNull();
  });
});
