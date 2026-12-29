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
  const api = {
    files: vi.fn().mockReturnValue(of([])), note: vi.fn().mockReturnValue(of(note)),
    save: vi.fn().mockReturnValue(of(soup)), upload: vi.fn().mockReturnValue(of({version: 'f1'})),
  };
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
    expect(draft.changes()).toEqual({description: null, status: 'resolved', title: 'Green soup', tags_remove: ['peas'],
      body: '', version: 'v1'});
  });

  it('sends only tag changes against the tags at open, including after a conflict', async () => {
    const {api, form, draft} = editor({...soup, tags: ['ready', 'peas']});
    draft.update({tags: ' Ready, mint, MINT'});
    expect(draft.changes()).toEqual({tags_add: ['mint'], tags_remove: ['peas']});
    draft.update({body: 'Hot'});
    api.save.mockReturnValueOnce(refuse(412, 'version_changed', {...soup, version: 'v2', tags: ['peas', 'salt']}));
    await form.save();
    await form.save(true);
    expect(api.save.mock.calls[1][2]).toEqual({body: 'Hot', version: 'v2', tags_add: ['mint'],
      tags_remove: ['peas'], idempotency_key: expect.any(String)});
  });

  it('ignores a textarea line ending conversion and sends edited text with CRLF', () => {
    const draft = new NoteDraft();
    draft.reset({...soup, body: 'Peas\r\nMint\r\n\r\n'});
    draft.update({body: 'Peas\nMint\n\n'});
    expect(draft.dirty()).toBe(false);
    draft.update({tags: 'peas, mint'});
    expect(draft.changes()).toEqual({tags_add: ['mint']});
    draft.update({body: 'Peas\nSalt\n\n'});
    expect(draft.changes().body).toBe('Peas\r\nSalt\r\n\r\n');
  });

  it.each([null, soup])('keeps the draft after a deleted replay and offers a fresh create for %s', async initial => {
    const {api, form, draft} = editor(initial);
    const saved = vi.fn();
    form.saved.subscribe(saved);
    draft.update({title: 'Bowl', body: 'Keep this', tags: 'mint'});
    api.save.mockReturnValueOnce(refuse(503, 'storage_unavailable'))
      .mockReturnValueOnce(of({id: 'bowl', path: 'knowledge/bowl.md', repeated: true, deleted: true}));
    await form.save();
    await form.save();
    expect(saved).not.toHaveBeenCalled();
    expect(form.locked()).toBe(false);
    expect(draft.value().body).toBe('Keep this');
    expect(draft.dirty()).toBe(true);
    expect(form.recovering()).toBe(true);
    expect(draft.original()).toBeNull();
    await form.save();
    expect(api.save.mock.calls[2][1]).toBeNull();
    expect(api.save.mock.calls[2][2]).toMatchObject({title: 'Bowl', body: 'Keep this', tags: ['mint']});
    expect(api.save.mock.calls[2][2].idempotency_key).not.toBe(api.save.mock.calls[0][2].idempotency_key);
  });

  it('checks the current path before upload and adjusts only staged links after a move', async () => {
    const {form, api, draft, text} = editor();
    text.value = 'Keep [old](old.pdf) ';
    text.setSelectionRange(text.value.length, text.value.length);
    form.add([new File([], 'plan.pdf')] as unknown as FileList);
    api.note.mockReturnValue(of({...soup, path: 'knowledge/other/soup.md'}));
    api.upload.mockReturnValueOnce(refuse(409, 'path_exists'));
    await form.save();
    expect(api.note).toHaveBeenCalledWith('garden', 'soup');
    expect(api.note.mock.invocationCallOrder[0]).toBeLessThan(api.upload.mock.invocationCallOrder[0]);
    expect(api.upload.mock.calls.map(c => c[1])).toEqual(['knowledge/other/plan.pdf', 'knowledge/other/plan-2.pdf']);
    expect(api.save.mock.calls[0][2].body).toBe('Keep [old](old.pdf) [plan.pdf](plan-2.pdf)');
    expect(api.save.mock.calls[0][2].folder).toBeUndefined();
    expect(draft.dirty()).toBe(false);
  });

  it('checks names again in the new folder before any upload', async () => {
    const {api, form} = editor();
    form.add([new File([], 'plan.pdf')] as unknown as FileList);
    api.note.mockReturnValue(of({...soup, path: 'knowledge/hot/soup.md'}));
    api.files.mockReturnValue(of([
      {path: 'knowledge/hot/PLAN.pdf', kind: 'file'},
      {path: 'knowledge/hot/Plan-2.pdf/menu.md', kind: 'note'},
    ]));
    await form.save();
    expect(api.upload.mock.calls.map(call => call[1])).toEqual(['knowledge/hot/plan-3.pdf']);
    expect(api.save.mock.calls[0][2].body).toContain('[plan.pdf](plan-3.pdf)');
  });

  it('updates a staged relative link after a move between a refusal and a retry', async () => {
    const {api, form} = editor();
    form.add([new File([], 'plan.pdf')] as unknown as FileList);
    api.save.mockReturnValueOnce(refuse(422, 'invalid_header'));
    await form.save();
    api.note.mockReturnValue(of({...soup, path: 'knowledge/hot/soup.md'}));
    api.files.mockReturnValue(of([{path: 'knowledge/recipes/plan.pdf', version: 'f1'}]));
    await form.save();
    expect(api.upload).toHaveBeenCalledOnce();
    expect(api.save.mock.calls[1][2].body).toContain('[plan.pdf](../recipes/plan.pdf)');
  });

  it('stops before uploading if the current note path cannot be read', async () => {
    const {form, api, draft} = editor();
    form.add([new File([], 'plan.pdf')] as unknown as FileList);
    api.note.mockReturnValue(refuse(404, 'not_found'));
    await form.save();
    expect(api.upload).not.toHaveBeenCalled();
    expect(api.save).not.toHaveBeenCalled();
    expect(draft.dirty()).toBe(true);
  });

  it('reports a failed file list separately from an upload with no answer', async () => {
    const {api, form} = editor();
    form.add([new File([], 'plan.pdf')] as unknown as FileList);
    api.files.mockReturnValueOnce(refuse(503, 'storage_unavailable'));
    await form.save();
    expect(api.upload).not.toHaveBeenCalled();
    expect(form.uploadUnknown()).toBe(false);
    expect(form.error()).toBe('Refused');
    api.upload.mockReturnValueOnce(refuse(503, 'storage_unavailable'));
    await form.save();
    expect(form.uploadUnknown()).toBe(true);
    expect(api.save).not.toHaveBeenCalled();
  });

  it('uses the undoable editing operation when dropping a file over selected words', () => {
    const {form, text} = editor();
    text.setSelectionRange(0, 5);
    const insert = vi.fn((_command: string, _ui: boolean, value: string) => {
      text.setRangeText(value);
      return true;
    });
    Object.defineProperty(document, 'execCommand', {value: insert, configurable: true});
    try {
      form.add([new File([], 'list.pdf')] as unknown as FileList);
      expect(insert).toHaveBeenCalledWith('insertText', false, '[list.pdf](list.pdf)');
      expect(text.value).toBe('[list.pdf](list.pdf) warm.');
    } finally {
      Reflect.deleteProperty(document, 'execCommand');
    }
  });

  it('can undo a replacement when the browser lacks insertText', async () => {
    const {api, form, text, draft} = editor();
    text.setSelectionRange(0, 5);
    form.add([new File([], 'list.pdf')] as unknown as FileList);
    const undo = new KeyboardEvent('keydown', {key: 'z', ctrlKey: true, cancelable: true});
    text.onkeydown = event => form.bodyKey(event);
    text.dispatchEvent(undo);
    expect(undo.defaultPrevented).toBe(true);
    expect(text.value).toBe(soup.body);
    expect(draft.dirty()).toBe(false);
    draft.update({tags: 'peas, mint'});
    await form.save();
    expect(api.upload).not.toHaveBeenCalled();
  });

  it('restores selected text when collision numbering clears native undo before a refusal', async () => {
    const {api, form, text, draft} = editor();
    text.setSelectionRange(0, 5);
    form.add([new File([], 'list.pdf')] as unknown as FileList);
    api.upload.mockReturnValueOnce(refuse(409, 'path_exists'));
    api.save.mockReturnValueOnce(refuse(422, 'invalid_header'));
    await form.save();
    text.value = draft.value().body;
    expect(text.value).toBe('[list.pdf](list-2.pdf) warm.');
    text.onkeydown = event => form.bodyKey(event);
    text.dispatchEvent(new KeyboardEvent('keydown', {key: 'z', ctrlKey: true, cancelable: true}));
    expect(text.value).toBe(soup.body);
    expect(draft.dirty()).toBe(false);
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
    text.onkeydown = e => form.bodyKey(e);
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
    api.files.mockReturnValue(of([{path: api.upload.mock.calls[0][1], version: 'f1', kind: 'file'}]));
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
