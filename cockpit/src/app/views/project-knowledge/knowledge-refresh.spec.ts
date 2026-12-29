import {ElementRef, SimpleChange, signal} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {Router} from '@angular/router';
import {TranslocoService} from '@jsverse/transloco';
import {of, Subject} from 'rxjs';
import {afterEach, beforeEach, describe, expect, it, vi} from 'vitest';
import {Base, Note} from '../../core/models/knowledge.model';
import {KnowledgeService} from '../../core/services/knowledge.service';
import {AppToastService} from '../../ui/toast';
import {KnowledgeDeletedComponent} from './knowledge-deleted.component';
import {KnowledgeHistoryComponent} from './knowledge-history.component';
import {KnowledgeListComponent} from './knowledge-list.component';
import {KnowledgeNoteComponent} from './knowledge-note.component';
import {ProjectKnowledgeComponent} from './project-knowledge.component';

const n = {kb_id: 'garden', id: 'soup', title: 'Soup', version: 'v3', status: 'active', type: 'plan',
  access: {can_edit: true, can_delete: true}, properties: {type: 'plan', status: 'draft', season: 'summer'}, path: 'knowledge/soup.md'} as unknown as Note;
const api = {
  note: vi.fn(), delete: vi.fn(), versions: vi.fn(),
  list: vi.fn(), deleted: vi.fn(),
};
const toast = {success: vi.fn(), warning: vi.fn(), show: vi.fn()};
const i18n = {translate: (key: string) => key};
const router = {navigate: vi.fn()};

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

function pageAt(id: string | null) {
  const page = TestBed.runInInjectionContext(() => new ProjectKnowledgeComponent());
  const noteId = signal(id);
  Object.assign(page, {project: signal('garden'), noteId});
  page.base.set({id: 'garden'} as Base);
  if (id) page.note.set(n);
  return {page, noteId};
}

describe('Knowledge write responses', () => {
  const links = {incoming: [], outgoing: [{id: 'mint', title: 'Mint'}]};
  const saved: Note = {...n, body: 'Chop.', index: {text: 'pending'}, links: null};

  it.each([null, 'soup'])('keeps the write when the indexed copy is older, starting at %s', id => {
    const {page, noteId} = pageAt(id);
    api.note.mockReturnValue(of({...n, body: 'Old', version: 'v1', links}));
    page.saved(saved);
    if (!id) {
      noteId.set('soup');
      page.ngOnChanges({noteId: new SimpleChange(null, 'soup', false)});
    }
    expect(page.note()).toEqual(saved);
    expect(api.note).toHaveBeenCalledOnce();
  });

  it('ignores link arrays from the old path even with identical bytes', () => {
    const {page} = pageAt(n.id);
    api.note.mockReturnValue(of({...n, links}));
    const moved = {...saved, path: 'knowledge/recipes/soup.md'};
    page.update(moved);
    expect(page.note()).toEqual(moved);
  });

  it('fills only the link arrays on cancel after accepting a conflict', () => {
    const {page} = pageAt(n.id);
    const current = {...n, body: 'Use this', links: {out: 1, in: 0}};
    page.note.set(current);
    const reply = new Subject();
    api.note.mockReturnValue(reply);
    page.cancel();
    expect(page.note()).toBe(current);
    expect(api.note).toHaveBeenCalledWith('garden', 'soup');
    reply.next({...n, title: 'Other', links});
    expect(page.note()).toEqual({...current, links});
  });

  it('reads history from the start on a move with unchanged contents', () => {
    const history = component(KnowledgeHistoryComponent);
    history.cursor.set('next');
    api.versions.mockReturnValue(of({versions: [], cursor: null}));
    history.ngOnChanges({note: new SimpleChange(n, {...n, path: 'knowledge/hot/soup.md'}, false)});
    expect(api.versions).toHaveBeenCalledWith('garden', n.id, null);
  });

  it('offers no restoration when only deletion is allowed', () => {
    const archived = {...n, access: {can_edit: false, can_delete: true}};
    const note = component(KnowledgeNoteComponent);
    Object.assign(note, {note: signal(archived)});
    const confirm = vi.spyOn(window, 'confirm').mockReturnValue(true);
    const {page} = pageAt(n.id);
    note.deleted.subscribe(() => page.removed(archived));
    api.delete.mockReturnValue(of({}));
    note.remove();
    expect(confirm).toHaveBeenCalledWith('knowledge.deleteOnly');
    expect(toast.show.mock.calls[0][1]?.action).toBeUndefined();
  });

  it('deduplicates overlapping pages, preserving order and the next cursor', () => {
    const list = component(KnowledgeListComponent);
    api.list.mockReturnValueOnce(of({notes: [n], total: 3, cursor: 'next'}))
      .mockReturnValueOnce(of({notes: [n, {...n, id: 'mint'}], total: 4, cursor: 'last'}));
    list.load();
    list.load(true);
    expect(list.notes().map(row => row.id)).toEqual(['soup', 'mint']);
    expect(list.cursor()).toBe('last');
    expect(list.shifted()).toBe(true);
  });

  it('places focus in the deleted view on opening', () => {
    const host = TestBed.inject(ElementRef).nativeElement;
    const heading = document.createElement('h2');
    heading.tabIndex = -1;
    host.append(heading);
    document.body.append(host);
    try {
      api.deleted.mockReturnValue(of({notes: [], cursor: null}));
      component(KnowledgeDeletedComponent).ngOnInit();
      TestBed.tick();
      expect(document.activeElement).toBe(heading);
    } finally { host.remove(); }
  });
});
