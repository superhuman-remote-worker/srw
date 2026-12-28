import {HttpErrorResponse} from '@angular/common/http';
import {ElementRef, signal} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {TranslocoService} from '@jsverse/transloco';
import {of, throwError} from 'rxjs';
import {afterEach, describe, expect, it, vi} from 'vitest';
import {Note} from '../../core/models/knowledge.model';
import {KnowledgeService} from '../../core/services/knowledge.service';
import {KnowledgeEditorComponent} from './knowledge-editor.component';
import {NoteDraft} from './note-draft';

const soup = {
  id: 'soup', kb_id: 'garden', title: 'Soup', type: 'plan', status: 'active', tags: ['peas'],
  path: 'knowledge/recipes/soup.md', description: 'Lunch', body: 'Serve warm.', version: 'v1',
  properties: {season: 'summer'},
} as unknown as Note;

function refuse(status: number, code: string, note?: Note) {
  return throwError(() => new HttpErrorResponse({status, error: {detail: {code, message: 'Refused', note}}}));
}

function editor(note: Note | null = soup, limit: number | undefined = 10) {
  const api = {files: vi.fn(() => of([])), save: vi.fn().mockReturnValue(of(soup)), upload: vi.fn().mockReturnValue(of({}))};
  const text = document.createElement('textarea');
  const host = document.createElement('div');
  host.append(text);
  TestBed.configureTestingModule({providers: [
    {provide: ElementRef, useValue: new ElementRef(host)},
    {provide: KnowledgeService, useValue: api},
    {provide: TranslocoService, useValue: {translate: (key: string) => key}},
  ]});
  const form = TestBed.runInInjectionContext(() => new KnowledgeEditorComponent());
  Object.assign(form, {note: signal(note), base: signal({id: 'garden', tags: {mint: 3}, limits: {file_bytes: limit}})});
  form.ngOnInit();
  text.value = form.draft.value().body;
  return {api, form, text, draft: form.draft};
}

afterEach(() => {
  TestBed.resetTestingModule();
  vi.restoreAllMocks();
});

describe('Knowledge editor', () => {
  it('sends only changed fields, including removal and an empty body', () => {
    const draft = new NoteDraft();
    draft.reset(soup);
    expect(draft.dirty()).toBe(false);
    draft.update({tags: 'peas, ', description: '', status: 'resolved', title: 'Green soup'});
    expect(draft.changes()).toEqual({description: null, status: 'resolved', title: 'Green soup'});
    draft.update({tags: '', body: ''});
    expect(draft.changes()).toEqual({description: null, status: 'resolved', title: 'Green soup', tags: [],
      body: '', version: 'v1'});
  });

  it('creates a note without a version and trims comma-separated tags', async () => {
    const {api, form, draft} = editor(null);
    draft.update({title: 'Soup', tags: ' peas, mint, ', body: 'Instructions', folder: 'knowledge/recipes'});
    await form.save();
    expect(api.save).toHaveBeenCalledWith('garden', null, {title: 'Soup', type: 'learning', status: 'active',
      tags: ['peas', 'mint'], body: 'Instructions', folder: 'knowledge/recipes', idempotency_key: expect.any(String)});
    expect(draft.dirty()).toBe(false);
  });

  it('keeps both texts for comparison and asks before using the current version', async () => {
    const {api, form, draft} = editor();
    api.save.mockReturnValueOnce(refuse(412, 'version_changed', {...soup, version: 'v2', body: 'Hot'}));
    draft.update({body: 'Cold'});
    await form.save();
    draft.comparing.set(true);
    expect(draft.value().body).toBe('Cold');
    expect(draft.conflict()?.body).toBe('Hot');
    await form.save();
    expect(api.save).toHaveBeenCalledOnce();
    vi.spyOn(window, 'confirm').mockReturnValueOnce(false).mockReturnValueOnce(true);
    form.useCurrent();
    expect(draft.value().body).toBe('Cold');
    form.useCurrent();
    expect(draft.dirty()).toBe(false);
    expect(draft.conflict()).toBeNull();
    draft.update({body: 'Warm'});
    expect(draft.changes()).toEqual({body: 'Warm', version: 'v2'});
  });

  it('guards Save mine with the latest version even after another change', async () => {
    const {api, form, draft} = editor();
    for (const version of ['v2', 'v3']) {
      api.save.mockReturnValueOnce(refuse(412, 'version_changed', {...soup, version}));
    }
    draft.update({body: 'Cold'});
    await form.save();
    await form.save(true);
    expect(draft.conflict()?.version).toBe('v3');
    await form.save(true);
    const sent = api.save.mock.calls.map(c => c[2]);
    expect(sent.map(s => s.version)).toEqual(['v1', 'v2', 'v3']);
    expect(sent.map(s => s.body)).toEqual(['Cold', 'Cold', 'Cold']);
    expect(new Set(sent.map(s => s.idempotency_key)).size).toBe(3);
  });

  it.each([0, 503])('retries the same request after status %i', async status => {
    const {api, form, draft} = editor();
    api.save.mockReturnValueOnce(refuse(status, 'storage_unavailable'));
    draft.update({body: 'Cold'});
    await form.save();
    expect(draft.value().body).toBe('Cold');
    expect(draft.retry()?.idempotency_key).toBeTruthy();
    await form.save();
    expect(api.save.mock.calls[0][2]).toBe(api.save.mock.calls[1][2]);
  });

  it.each([['invalid_path', 'folder'], ['path_exists', 'folder'], ['invalid_header', 'body'],
    ['note_too_large', 'body'], ['id_exists', 'title'], ['owner_only', '']])('reports %s at the field', async (code, field) => {
    const {api, form, draft} = editor(null);
    draft.update({title: 'Soup'});
    api.save.mockReturnValueOnce(refuse(409, code, soup));
    await form.save();
    expect(form.field()).toBe(field);
    expect(form.error()).toBe('Refused');
    if (field === 'title') expect(form.existing()?.id).toBe(soup.id);
    expect(draft.dirty()).toBe(true);
  });

  it('guards only unsaved changes for routing, cancel and browser close', () => {
    const {form, draft} = editor();
    const ask = vi.spyOn(window, 'confirm').mockReturnValueOnce(false).mockReturnValueOnce(true);
    expect(form.canLeave()).toBe(true);
    const event = {preventDefault: vi.fn()} as unknown as BeforeUnloadEvent;
    form.unload(event);
    expect(event.preventDefault).not.toHaveBeenCalled();
    draft.update({body: 'Cold'});
    expect(form.canLeave()).toBe(false);
    expect(form.canLeave()).toBe(true);
    form.unload(event);
    expect(event.preventDefault).toHaveBeenCalledOnce();
    draft.update({body: soup.body});
    expect(form.canLeave()).toBe(true);
    expect(ask).toHaveBeenCalledTimes(2);
  });

  it('indents only lists and lets Escape then Tab or Shift+Tab move focus', () => {
    const {form, text} = editor();
    text.onkeydown = e => form.indent(e);
    const press = (key: string, shiftKey = false) => text.dispatchEvent(new KeyboardEvent('keydown', {key, shiftKey, cancelable: true}));
    expect(press('Tab')).toBe(true);
    text.value = '- Peas';
    expect(press('Tab')).toBe(false);
    expect(text.value).toBe('  - Peas');
    press('Escape');
    expect(press('Tab')).toBe(true);
    expect(press('Tab', true)).toBe(true);
  });

  it('stages a pasted picture at the cursor and avoids a second upload after refusal', async () => {
    const {api, text, form, draft} = editor();
    text.setSelectionRange(0, 0);
    form.add([new File(['pea'], 'image.png', {type: 'image/png'})] as unknown as FileList, true);
    expect(draft.value().body).toMatch(/^!\[Soup-\d{4}-\d\d-\d\d.png\].+Serve warm\.$/);
    expect(api.upload).not.toHaveBeenCalled();
    api.save.mockReturnValueOnce(refuse(422, 'invalid_header'));
    await form.save();
    expect(api.upload.mock.invocationCallOrder[0]).toBeLessThan(api.save.mock.invocationCallOrder[0]);
    expect(api.upload.mock.calls[0][1]).toMatch(/^knowledge\/recipes\/Soup-/);
    draft.update({title: 'Lunch'});
    await form.save();
    expect(api.upload).toHaveBeenCalledOnce();
    expect(api.save).toHaveBeenCalledTimes(2);
  });

  it('refuses oversized files immediately and sends nothing when a link is removed', async () => {
    const {api, form, draft} = editor();
    form.add([new File(['a'.repeat(11)], 'big.txt')] as unknown as FileList);
    expect(form.field()).toBe('body');
    expect(draft.dirty()).toBe(false);
    form.add([new File(['a'], 'list.pdf')] as unknown as FileList);
    draft.update({body: 'New text'});
    await form.save();
    expect(api.upload).not.toHaveBeenCalled();
  });

  it('disables attachment handling without the server limit', () => {
    const {api, form, draft} = editor(soup, 0);
    form.add([new File(['a'], 'list.pdf')] as unknown as FileList);
    expect(api.upload).not.toHaveBeenCalled();
    expect(draft.dirty()).toBe(false);
  });
});
