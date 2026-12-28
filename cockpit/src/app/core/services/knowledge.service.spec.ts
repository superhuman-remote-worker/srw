import {provideHttpClient, withInterceptors} from '@angular/common/http';
import {HttpTestingController, provideHttpClientTesting} from '@angular/common/http/testing';
import {TestBed} from '@angular/core/testing';
import {afterEach, beforeEach, describe, expect, it, vi} from 'vitest';
import {environment} from '../environment';
import {authInterceptor} from '../interceptors/auth.interceptor';
import {Note, STATUSES} from '../models/knowledge.model';
import {KnowledgeService} from './knowledge.service';
import {SessionService} from './session.service';

const root = environment.apiUrl + '/knowledge';
const base = root + '/bases/garden';
const url = base + '/notes/pea%20soup';

describe('KnowledgeService', () => {
  let http: HttpTestingController;
  let api: KnowledgeService;
  beforeEach(() => {
    TestBed.configureTestingModule({providers: [
      provideHttpClient(withInterceptors([authInterceptor])), provideHttpClientTesting(),
      {provide: SessionService, useValue: {}},
    ]});
    http = TestBed.inject(HttpTestingController);
    api = TestBed.inject(KnowledgeService);
  });
  afterEach(() => {
    http.verify();
    TestBed.resetTestingModule();
  });

  it('combines filters with sort and keeps the page token intact', () => {
    api.list('garden', {tag: 'mint', status: 'active', type: 'plan'}, 'title', 'a+b').subscribe();
    const req = http.expectOne(r => r.url === base + '/notes');
    expect(req.request.params.toString()).toBe('tag=mint&status=active&type=plan&sort=title&order=asc&cursor=a%2Bb');
    req.flush({notes: [], cursor: null});
  });

  it('searches only this base with the same filters and supports all statuses', () => {
    for (const filters of [{tag: 'mint'}, {tag: 'peas', status: 'resolved', type: 'plan'}]) {
      api.search('garden', 'pea', filters).subscribe();
      const req = http.expectOne({url: root + '/search', method: 'POST'});
      expect(req.request.body).toEqual({query: 'pea', bases: ['garden'], limit: 50, status: STATUSES, ...filters});
      req.flush({hits: []});
    }
  });

  it('requests links now and only the selected version for an older note', () => {
    api.note('garden', 'pea soup').subscribe();
    http.expectOne(url + '?include=links').flush({});
    api.note('garden', 'pea soup', 'abc').subscribe();
    http.expectOne(url + '?commit=abc').flush({});
  });

  it('keeps the write body and passes a conflict including the note to the caller', () => {
    api.save('garden', null, {title: 'Pea soup'}).subscribe();
    expect(http.expectOne({method: 'POST', url: base + '/notes'}).request.body).toEqual({title: 'Pea soup'});
    const error = vi.fn();
    api.save('garden', 'pea soup', {body: '', version: 'v'}).subscribe({error});
    const req = http.expectOne({url, method: 'PATCH'});
    expect(req.request.body).toEqual({body: '', version: 'v'});
    req.flush({detail: {note: {version: 'v2'}}}, {status: 412, statusText: 'Changed'});
    expect(error.mock.calls[0][0].error.detail.note.version).toBe('v2');
  });

  it('guards deletion with the version read and sends exactly {} to undo', () => {
    api.delete('garden', {id: 'pea soup', version: 'v'} as Note).subscribe();
    expect(http.expectOne({method: 'DELETE', url}).request.headers.get('If-Match')).toBe('"v"');
    api.restore('garden', 'pea soup').subscribe();
    expect(http.expectOne({method: 'POST', url: url + '/restore'}).request.body).toEqual({});
  });

  it('keeps the file version with the bytes of an uncertain upload', () => {
    const found = vi.fn();
    const body = new Blob(['peas']);
    api.fileWithVersion('garden', 'knowledge/peas.txt').subscribe(found);
    http.expectOne(base + '/files/knowledge/peas.txt').flush(body, {headers: {ETag: '"file-version"'}});
    expect(found).toHaveBeenCalledWith({body, version: 'file-version'});
  });

  it('sends raw bytes, signed in, create-only, and rejects unsafe paths before HTTP', () => {
    const file = new File(['peas'], 'peas.txt');
    api.upload('garden', 'knowledge/Fresh peas.txt', file).subscribe();
    const req = http.expectOne({method: 'PUT', url: base + '/files/knowledge/Fresh%20peas.txt'}).request;
    expect(req.body).toBe(file);
    expect(req.withCredentials).toBe(true);
    expect(req.headers.get('If-None-Match')).toBe('*');
    expect(req.headers.get('X-CSRF')).toBe('1');
    expect(req.headers.get('ngsw-bypass')).toBe('1');
    const error = vi.fn();
    for (const path of ['knowledge/../x', 'knowledge//x', 'memory/x', 'knowledge/..\\x']) {
      api.upload('garden', path, file).subscribe({error});
    }
    expect(error).toHaveBeenCalledTimes(4);
  });
});
