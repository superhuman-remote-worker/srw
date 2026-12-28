import {HttpErrorResponse} from '@angular/common/http';
import {ElementRef, signal} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {Router} from '@angular/router';
import {TranslocoService} from '@jsverse/transloco';
import {of, Subject, throwError} from 'rxjs';
import {afterEach, beforeEach, describe, expect, it, vi} from 'vitest';
import {NOTE_TYPES, Note, Version} from '../../core/models/knowledge.model';
import {KnowledgeService} from '../../core/services/knowledge.service';
import {AppToastService} from '../../ui/toast';
import {boundedDiff} from './knowledge-compare.component';
import {KnowledgeDeletedComponent} from './knowledge-deleted.component';
import {message} from './knowledge-error';
import {KnowledgeHistoryComponent} from './knowledge-history.component';
import {KnowledgeListComponent} from './knowledge-list.component';
import {KnowledgeMoveComponent} from './knowledge-move.component';
import {KnowledgeNoteComponent} from './knowledge-note.component';
import {ProjectKnowledgeComponent} from './project-knowledge.component';
import en from '../../../assets/i18n/en.json';
import de from '../../../assets/i18n/de-DE.json';

const n = {kb_id: 'garden', id: 'soup', title: 'Soup', version: 'v3', status: 'active', type: 'plan',
  properties: {type: 'plan', status: 'draft', season: 'summer'}, path: 'knowledge/soup.md'} as unknown as Note;
const earlier = {commit: 'abc', version: 'v2'} as Version;
const deleted = {...n, deleted_at: '2026-10-10'};
const api = {
  save: vi.fn(), restore: vi.fn(), note: vi.fn(), delete: vi.fn(), versions: vi.fn(), base: vi.fn(),
  list: vi.fn(), search: vi.fn(), deleted: vi.fn(),
};
const toast = {success: vi.fn(), warning: vi.fn(), show: vi.fn()};
const i18n = {translate: (key: string) => key};
const router = {navigate: vi.fn()};
const failure = (status: number, code: string) => throwError(() =>
  new HttpErrorResponse({status, error: {detail: {code, path: n.path}}}));

function component<T extends object>(type: new () => T) {
  const instance = TestBed.runInInjectionContext(() => new type());
  return Object.assign(instance, {note: signal(n), base: signal({id: 'garden'})});
}

beforeEach(() => {
  TestBed.configureTestingModule({providers: [
    {provide: ElementRef, useValue: new ElementRef(document.createElement('div'))},
    {provide: KnowledgeService, useValue: api}, {provide: AppToastService, useValue: toast},
    {provide: Router, useValue: router}, {provide: TranslocoService, useValue: i18n},
  ]});
});

afterEach(() => {
  TestBed.resetTestingModule();
  vi.resetAllMocks();
  vi.restoreAllMocks();
});

describe('Knowledge list and note', () => {
  it('names all 15 filter types in both languages', () => {
    expect(NOTE_TYPES).toHaveLength(15);
    for (const lang of [en, de]) expect(Object.keys(lang.knowledge.types).sort()).toEqual([...NOTE_TYPES].sort());
  });

  it('drops stale pages and preserves hit section, snippet and pending count', () => {
    const list = component(KnowledgeListComponent);
    const late = new Subject();
    api.list.mockReturnValue(late);
    list.load();
    list.query = 'peas';
    api.search.mockReturnValue(of({hits: [{note: n, snippet: 'Add peas', section: 'Lunch'}], notice: null, pending: 2}));
    list.filter('tag', 'mint');
    late.next({notes: [], total: 0, cursor: null});
    expect(api.search).toHaveBeenCalledWith('garden', 'peas', {tag: 'mint'});
    expect(list.notes()[0]).toMatchObject({preview: 'Add peas', section: 'Lunch'});
    expect(list.pending()).toBe(2);
  });

  it('cancels the previous read when the address changes', () => {
    const page = TestBed.runInInjectionContext(() => new ProjectKnowledgeComponent());
    const id = signal('soup');
    Object.assign(page, {project: signal('garden'), noteId: id});
    const late = new Subject();
    api.base.mockReturnValue(of({id: 'garden'}));
    api.note.mockReturnValueOnce(late).mockReturnValueOnce(of({...n, id: 'peas'}));
    page.ngOnChanges({});
    id.set('peas');
    page.ngOnChanges({});
    late.next(n);
    expect(page.note()?.id).toBe('peas');
    id.set('');
    page.ngOnChanges({});
    expect(page.note()).toBeNull();
  });

  it('recognises a skipped file even when the missing note answers before the base', () => {
    const page = TestBed.runInInjectionContext(() => new ProjectKnowledgeComponent());
    Object.assign(page, {project: signal('garden'), noteId: signal('soup')});
    const base = new Subject();
    api.base.mockReturnValue(base);
    api.note.mockReturnValue(failure(404, 'not_found'));
    const translate = vi.spyOn(i18n, 'translate');
    page.ngOnChanges({});
    base.next({index: {skipped: [{path: 'knowledge/recipes/soup.md', reason: 'Invalid header'}]}});
    expect(page.error()).toBe('knowledge.broken');
    expect(translate).toHaveBeenCalledWith('knowledge.broken', {path: 'knowledge/recipes/soup.md'});
  });

  it('names a broken file, keeps raw fields and sends status alone', () => {
    const translate = vi.fn().mockReturnValue('broken');
    expect(message(new HttpErrorResponse({error: {detail: {code: 'invalid_header', path: n.path}}}),
      {translate} as unknown as TranslocoService)).toBe('broken');
    expect(translate).toHaveBeenCalledWith('knowledge.broken', {path: n.path});
    const note = component(KnowledgeNoteComponent);
    expect(note.extra()).toEqual([['status', 'draft'], ['season', 'summer']]);
    api.save.mockReturnValue(of(n));
    note.changeStatus('archived');
    expect(api.save).toHaveBeenCalledWith('garden', 'soup', {status: 'archived'});
  });

  it('asks once per delete action and restores the deleted id through Undo', () => {
    const note = component(KnowledgeNoteComponent);
    const page = TestBed.runInInjectionContext(() => new ProjectKnowledgeComponent());
    Object.assign(page, {project: signal('garden'), noteId: signal(null)});
    const confirm = vi.spyOn(window, 'confirm').mockReturnValueOnce(false).mockReturnValueOnce(true);
    note.deleted.subscribe(() => page.removed(n));
    api.delete.mockReturnValue(of({}));
    api.restore.mockReturnValue(of(n));
    note.remove();
    expect(api.delete).not.toHaveBeenCalled();
    note.remove();
    expect(confirm).toHaveBeenCalledTimes(2);
    expect(api.delete).toHaveBeenCalledWith('garden', n);
    expect(api.restore).not.toHaveBeenCalled();
    toast.show.mock.calls[0][1].action.run();
    expect(api.restore).toHaveBeenCalledWith('garden', 'soup');
    expect(router.navigate).toHaveBeenLastCalledWith(['/projects', 'garden'], {queryParams: {tab: 'knowledge', note: 'soup'}});
  });

  it('defaults to moving links, respects the unchecked box and counts only notes', () => {
    const move = component(KnowledgeMoveComponent);
    move.ngOnInit();
    expect(move.path()).toBe(n.path);
    expect(move.links()).toBe(true);
    move.path.set('knowledge/recipes/soup.md');
    move.links.set(false);
    api.save.mockReturnValue(of({links_updated: [{id: 'peas'}, {id: null}]}));
    const translate = vi.spyOn(i18n, 'translate');
    move.move();
    expect(api.save).toHaveBeenCalledWith('garden', n.id, {path: move.path(), update_links: false});
    expect(translate).toHaveBeenCalledWith('knowledge.movedOne', {count: 1});
  });
});

describe('History and deleted notes', () => {
  it('keeps the cursor even on an empty page and requests the version for comparison', () => {
    const history = component(KnowledgeHistoryComponent);
    api.versions.mockReturnValueOnce(of({versions: [], cursor: 'next'}))
      .mockReturnValueOnce(of({versions: [earlier], cursor: null}));
    history.load();
    expect(history.cursor()).toBe('next');
    history.load();
    expect(api.versions).toHaveBeenLastCalledWith('garden', 'soup', 'next');
    expect(history.rows()).toEqual([earlier]);
    api.note.mockReturnValue(of({...n, body: 'Old soup'}));
    history.view(earlier, true);
    expect(api.note).toHaveBeenCalledWith('garden', n.id, 'abc');
    expect(history.old()?.body).toBe('Old soup');
    expect(history.compare()).toBe(true);
  });

  it('confirms restore with the current version and reloads after 412', () => {
    const history = component(KnowledgeHistoryComponent);
    const reload = vi.fn();
    history.reload.subscribe(reload);
    vi.spyOn(window, 'confirm').mockReturnValueOnce(false).mockReturnValueOnce(true);
    api.restore.mockReturnValue(failure(412, 'version_changed'));
    history.restore(earlier);
    expect(api.restore).not.toHaveBeenCalled();
    history.restore(earlier);
    expect(api.restore).toHaveBeenCalledWith('garden', 'soup', {commit: 'abc', version: 'v3'});
    expect(toast.warning).toHaveBeenCalledWith('knowledge.restoreChanged');
    expect(reload).toHaveBeenCalledOnce();
  });

  it('bounds both total text and the line comparison table', () => {
    expect(boundedDiff('a', 'b')?.map(l => l.type)).toEqual(['del', 'add']);
    expect(boundedDiff('a'.repeat(300000), 'b')).toBeNull();
    expect(boundedDiff('\n'.repeat(1100), '\n'.repeat(1100))).toBeNull();
  });

  it('skips deletion and empty pages, then reads the last text', () => {
    const page = component(KnowledgeDeletedComponent);
    api.versions.mockReturnValueOnce(of({versions: [{version: null}], cursor: 'one'}))
      .mockReturnValueOnce(of({versions: [], cursor: 'two'}))
      .mockReturnValueOnce(of({versions: [earlier], cursor: 'three'}));
    api.note.mockReturnValue(of(n));
    page.view(deleted);
    expect(api.versions).toHaveBeenCalledTimes(3);
    expect(api.note).toHaveBeenCalledWith('garden', n.id, 'abc');
    expect(page.old()).toBe(n);
  });

  it('offers another path only when the old path is taken', () => {
    const page = component(KnowledgeDeletedComponent);
    api.restore.mockReturnValueOnce(failure(409, 'path_exists')).mockReturnValueOnce(of(n));
    page.restore(deleted);
    expect(api.restore).toHaveBeenCalledWith('garden', n.id, {});
    expect(page.taken()).toBe(n.id);
    page.path.set('knowledge/lunch.md');
    page.restore(deleted);
    expect(api.restore).toHaveBeenLastCalledWith('garden', n.id, {path: 'knowledge/lunch.md'});
  });
});
