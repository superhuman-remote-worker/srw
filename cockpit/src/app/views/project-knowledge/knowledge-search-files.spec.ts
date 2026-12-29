import {KeyValuePipe} from '@angular/common';
import {provideHttpClient} from '@angular/common/http';
import {HttpTestingController, provideHttpClientTesting} from '@angular/common/http/testing';
import {NO_ERRORS_SCHEMA, signal} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {provideRouter, RouterLink} from '@angular/router';
import {TranslocoPipe, TranslocoTestingModule} from '@jsverse/transloco';
import {provideTranslocoLocale} from '@jsverse/transloco-locale';
import {afterEach, beforeEach, describe, expect, it, vi} from 'vitest';
import en from '../../../assets/i18n/en.json';
import {environment} from '../../core/environment';
import {STATUSES} from '../../core/models/knowledge.model';
import {AppButtonComponent} from '../../ui/button';
import {AppIconComponent} from '../../ui/icon';
import {KnowledgeDatePipe} from './knowledge-date.pipe';
import {KnowledgeFilePageComponent} from './knowledge-file-page.component';
import {KnowledgeFileResultsComponent} from './knowledge-file-results.component';
import {KnowledgeListComponent} from './knowledge-list.component';

const base = environment.apiUrl + '/knowledge/bases/garden';
const listing = base + '/files?include=links';
const search = environment.apiUrl + '/knowledge/search';
const limit = 25 * 1024 * 1024;
const photo = {path: 'knowledge/Tea #2.png', size: limit, kind: 'file', media_type: 'image/png',
  version: 'v1', modified_at: '2026-12-27T10:00:00', links: {in: 200, incoming: [
    {id: 'tea', title: 'Tea', label: null}, {id: 'cup', title: 'A cup', label: 'Green tea'},
  ]}};
const pdf = {...photo, path: 'knowledge/plan.pdf', media_type: 'application/pdf', size: 2450000};
const note = {id: 'cup', title: 'A cup', status: 'active', type: 'plan', tags: []};
const pictures = Array.from({length: 7}, (_, i) => ({...photo, path: 'knowledge/' + i + '.png'}));
const png = () => new Blob(['tea'], {type: 'image/png'});

describe('Knowledge files', () => {
  let http: HttpTestingController;
  const revoke = vi.fn();
  const observed = new Set<Element>();
  let intersect: (visible: boolean) => void;

  beforeEach(() => {
    vi.stubGlobal('IntersectionObserver', class {
      constructor(cb: IntersectionObserverCallback) {
        intersect = visible => cb([...observed].map(target => ({target, isIntersecting: visible} as IntersectionObserverEntry)),
          this as unknown as IntersectionObserver);
      }
      observe(el: Element) { observed.add(el); }
      unobserve(el: Element) { observed.delete(el); }
      disconnect() { observed.clear(); }
    });
    vi.stubGlobal('URL', class extends URL {
      static override createObjectURL = () => 'blob:tea';
      static override revokeObjectURL = revoke;
    });
    TestBed.configureTestingModule({
      imports: [TranslocoTestingModule.forRoot({
        langs: {en}, translocoConfig: {availableLangs: ['en'], defaultLang: 'en'}, preloadLangs: true,
      })],
      providers: [provideRouter([]), provideTranslocoLocale(), provideHttpClient(), provideHttpClientTesting()],
    }).overrideComponent(KnowledgeListComponent, {set: {
      styleUrl: undefined, schemas: [NO_ERRORS_SCHEMA],
      imports: [RouterLink, KeyValuePipe, TranslocoPipe, KnowledgeDatePipe, KnowledgeFileResultsComponent, AppButtonComponent],
    }}).overrideComponent(KnowledgeFileResultsComponent, {set: {styleUrl: undefined}})
      .overrideComponent(KnowledgeFilePageComponent, {set: {styleUrl: undefined}})
      .overrideComponent(AppIconComponent, {set: {styleUrl: undefined}})
      .overrideComponent(AppButtonComponent, {set: {styleUrl: undefined, outputs: ['clicked']}});
    http = TestBed.inject(HttpTestingController);
  });

  afterEach(() => {
    http.verify();
    TestBed.resetTestingModule();
    vi.useRealTimers();
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
    vi.clearAllMocks();
  });

  function list(notes = 1) {
    const fixture = TestBed.createComponent(KnowledgeListComponent);
    const component = fixture.componentInstance;
    Object.assign(component, {base: signal({id: 'garden', notes, types: {}, tags: {}, index: {skipped: []}, access: {}})});
    const render = () => fixture.detectChanges();
    const run = (query: string) => {
      component.query = query;
      component.load();
      render();
      return http.expectOne(search);
    };
    return {component, run, render, host: fixture.nativeElement as HTMLElement};
  }

  it('loads picture errors on demand and shows where pictures go', () => {
    const {component, host, render} = list();
    const base = {...component.base(), index: {skipped: [], files: {
      pending: 12, failed: 2, outside: true, model: 'Palette',
    }}};
    const selected = signal<typeof base | {index: {skipped: never[]; files: null}}>(base);
    Object.assign(component, {base: selected});
    render();
    expect(host.textContent).toContain('Pictures of this knowledge base are sent to Palette, outside your network.');
    expect(host.textContent).toContain('12 pictures are waiting to be searchable, 2 cannot be searched');
    http.expectNone(() => true);
    const fold = host.querySelector('details')!;
    fold.open = true;
    fold.dispatchEvent(new Event('toggle'));
    http.expectOne(environment.apiUrl + '/knowledge/bases/garden/files').flush({files: [
      {...photo, index: {embedding: 'failed', error: 'The file is damaged'}}, pdf,
    ]});
    render();
    expect(fold.textContent).toContain('The file is damaged');
    expect(fold.textContent).not.toContain(pdf.path);
    selected.set({...base, index: {files: null, skipped: []}});
    render();
    expect(host.textContent).toContain('Pictures in this knowledge base are not searched.');
    expect(host.textContent).not.toContain('Palette');
  });

  it('refreshes open reasons and counts without repeating a search or losing Show all', () => {
    vi.useFakeTimers();
    const {component, run, render, host} = list();
    const summary = (pending: number, failed: number) => ({
      ...component.base(), index: {skipped: [], files: {pending, failed}},
    });
    Object.assign(component, {base: signal(summary(3, 1))});
    render();
    const fold = host.querySelector('details')!;
    fold.open = true;
    vi.advanceTimersByTime(0);
    const reason = (error: string) => http.expectOne(base + '/files').flush({files: [
      {...photo, index: {embedding: 'failed', error}},
    ]});
    reason('Damaged');
    run('tea').flush({hits: [], files: pictures.slice(0, 5), pending_files: 0});
    component.showAll();
    http.expectOne(search).flush({hits: [], files: pictures, pending_files: 0});
    component.query = 'not submitted';
    render();
    const tick = () => vi.advanceTimersByTime(30_000);
    const visible = vi.spyOn(document, 'visibilityState', 'get').mockReturnValue('hidden');
    tick();
    http.expectNone(base);
    visible.mockReturnValue('visible');
    tick();
    http.expectOne(base).flush(summary(2, 1));
    render();
    reason('Too large');
    render();
    expect(fold.open).toBe(true);
    expect(fold.textContent).toContain('2 pictures');
    expect(fold.textContent).toContain('Too large');
    tick();
    http.expectOne(base).flush(summary(0, 0));
    render();
    expect(host.querySelector('details')).toBeNull();
    expect(host.textContent).not.toContain('waiting');
    expect(host.querySelectorAll('.tile')).toHaveLength(7);
    expect(component.query).toBe('not submitted');
    tick();
    http.expectNone(() => true);
  });

  it('keeps refreshing when only notes wait and recovers from a failed read', () => {
    vi.useFakeTimers();
    const {component, render, host} = list();
    const current = component.base();
    Object.assign(component, {base: signal({...current, index: {skipped: [], pending: 2}})});
    render();
    expect(host.textContent).toContain('still misses 2 notes');
    vi.advanceTimersByTime(30_000);
    http.expectOne(base).flush(null, {status: 503, statusText: 'Busy'});
    vi.advanceTimersByTime(30_000);
    http.expectOne(base).flush({...current, index: {skipped: [], pending: 0}});
    render();
    expect(host.textContent).not.toContain('still misses');
    vi.advanceTimersByTime(30_000);
    http.expectNone(() => true);
  });

  it('finds files without notes, ignores note rows, and clears stale matches for older answers and errors', () => {
    const {component, run, render, host} = list(0);
    component.ngOnChanges();
    render();
    http.expectOne(listing).flush({files: [{kind: 'note', path: 'knowledge/cup.md'}]});
    render();
    expect(host.querySelector('.search')).toBeNull();
    expect(host.textContent).toContain(en.knowledge.empty);
    component.load();
    http.expectOne(listing).flush({files: [photo]});
    render();
    expect(host.querySelector('.search')).toBeTruthy();
    expect(host.querySelector('.empty, .filters')).toBeNull();
    const req = run('tea');
    expect(host.textContent).toContain(en.knowledge.searching);
    req.flush({hits: [], files: [photo, pdf]});
    render();
    expect(host.querySelector('.empty, .files button')).toBeNull();
    expect(host.querySelector('.caption')?.textContent).toBe('Green tea');
    expect(host.querySelector('.document')?.textContent).toContain('plan.pdf');
    expect(host.querySelector('.document')?.textContent).toContain('2.5 MB');
    expect(new URL(host.querySelector<HTMLAnchorElement>('.tile')!.href).searchParams.get('file')).toBe(photo.path);
    run('plan').flush({hits: [{note, snippet: 'brew tea'}]});
    render();
    expect(host.querySelector('.files')).toBeNull();
    expect(host.querySelector('.card')?.textContent).toContain('brew tea');
    run('missing').flush({files: [], hits: []});
    render();
    expect(host.textContent).toContain(en.knowledge.noResults);
    run('failure').flush(null, {status: 503, statusText: 'Busy'});
    render();
    expect(host.querySelector('.empty, .files')).toBeNull();
    expect(host.textContent).toContain(en.knowledge.failed);
  });

  it('offers a search of only pictures and files when few or none match', () => {
    const {component, run, render, host} = list();
    const button = () => [...host.querySelectorAll('button')].find(b => b.textContent?.includes(en.knowledge.onlyFiles));
    run('tea').flush({hits: [], files: []});
    render();
    expect(button()).toBeUndefined();
    component.index.set({skipped: [], files: {
      total: 7, pictures: 7, ready: 7, failed: 0, pending: 0, embedding: 'on', model: 'Palette', outside: false,
    }});
    component.filters = {type: 'plan'};
    run('tea').flush({hits: [], files: []});
    render();
    expect(button()).toBeUndefined();
    component.filters = {};
    run('tea').flush({hits: [], files: []});
    render();
    button()!.click();
    const request = http.expectOne(search);
    expect(request.request.body.kind).toEqual(['file']);
    request.flush({hits: [], files: pictures});
    render();
    expect(host.querySelectorAll('.tile')).toHaveLength(7);
    expect(button()).toBeUndefined();
  });

  it('expands a full batch with the submitted filters, retaining notes on failure and cancelling on a new search', () => {
    const {component, run, render, host} = list();
    component.filters = {status: 'active'};
    const req = run(' tea ');
    expect(req.request.body.kind).toBeUndefined();
    const notice = 'Pictures were searched by name only, because the picture model did not answer';
    req.flush({hits: [{note, snippet: 'brew tea'}], files: pictures.slice(0, 5), files_notice: notice, pending_files: 3});
    render();
    expect(host.querySelector('.files h3')?.textContent?.trim()).toBe('Files');
    expect(host.textContent).toContain(notice);
    expect(host.textContent).toContain('3 pictures are not ready yet');
    const more = () => {
      host.querySelector<HTMLButtonElement>('.files button')!.click();
      return http.expectOne(search);
    };
    component.query = 'not submitted';
    const request = more();
    expect(request.request.body).toEqual({query: 'tea', bases: ['garden'], status: 'active', limit: 50, kind: ['file']});
    request.flush(null, {status: 500, statusText: 'Oops'});
    render();
    expect(host.textContent).toContain(en.knowledge.failed);
    expect(host.querySelectorAll('.tile')).toHaveLength(5);
    more().flush({hits: [], files: pictures, pending_files: 1});
    render();
    expect(host.querySelector('.files h3')?.textContent).toContain('Files (7)');
    expect(host.textContent).not.toContain(notice);
    expect(host.textContent).toContain('1 picture is not ready yet');
    expect(host.querySelector('.card')?.textContent).toContain('brew tea');
    expect(host.querySelectorAll('.tile')).toHaveLength(7);
    expect(host.querySelector('.files button')).toBeNull();
    run('mint').flush({hits: [], files: pictures});
    render();
    expect(host.querySelectorAll('.tile')).toHaveLength(6);
    const late = more();
    run('lemon').flush({hits: []});
    render();
    expect(late.cancelled).toBe(true);
    expect(host.textContent).not.toContain("not ready yet");
    expect(host.querySelector('.files')).toBeNull();
  });

  it('only loads visible raster tiles up to 25 MB, three at a time, and releases them on a new search', () => {
    const {run, render, host} = list();
    const req = run('tea');
    expect(req.request.body.status).toEqual(STATUSES);
    req.flush({files: [...pictures.slice(0, 4), {...photo, size: limit + 1},
      {...photo, path: 'knowledge/tea.svg', media_type: 'image/svg+xml'}, pdf], hits: []});
    render();
    expect([...host.querySelectorAll('.caption')].slice(-2).map(el => el.textContent)).toEqual(['Tea #2.png', 'tea.svg']);
    expect(observed.size).toBe(4);
    intersect(false);
    http.expectNone(() => true);
    intersect(true);
    const first = http.match(() => true);
    expect(first.map(r => r.request.url)).toEqual([0, 1, 2].map(n => base + '/files/knowledge/' + n + '.png'));
    intersect(false);
    first[0].flush(png());
    http.expectNone(() => true);
    intersect(true);
    const fourth = http.expectOne(base + '/files/knowledge/3.png');
    first[1].flush(new Blob(['x'], {type: 'image/svg+xml'}));
    render();
    expect(host.querySelectorAll('img')).toHaveLength(1);
    expect(host.querySelectorAll('.caption')[1].textContent).toBe('1.png');
    run('coffee').flush({hits: []});
    expect(fourth.cancelled && first[2].cancelled).toBe(true);
    expect(revoke).toHaveBeenCalledWith('blob:tea');
  });

  function detail() {
    const fixture = TestBed.createComponent(KnowledgeFilePageComponent);
    fixture.componentRef.setInput('project', 'garden');
    const open = (path: string) => {
      fixture.componentRef.setInput('path', path);
      fixture.detectChanges();
      return http.expectOne(listing);
    };
    return {open, render: () => fixture.detectChanges(), host: fixture.nativeElement as HTMLElement};
  }

  it('opens the exact path, shows the supplied note links and total, and handles a missing or deleted file', () => {
    const {open, render, host} = detail();
    open(photo.path).flush({files: [pdf, {...photo, index: {embedding: 'failed', error: 'Too many pixels'}}]});
    http.expectOne(base + '/files/knowledge/Tea%20%232.png').flush(png());
    render();
    expect(host.querySelector('img')?.alt).toBe('Green tea');
    expect(host.textContent).toContain(photo.path);
    expect(host.textContent).toContain('Cannot be searched');
    expect(host.textContent).toContain('Too many pixels');
    expect(host.textContent).toContain('27 Dec 2026');
    expect(host.textContent).toContain('2 of 200 notes');
    expect([...host.querySelectorAll('.links a')].map(a => a.getAttribute('href'))).toEqual([
      '/projects/garden?tab=knowledge&note=tea', '/projects/garden?tab=knowledge&note=cup',
    ]);
    const late = open(pdf.path);
    open('knowledge/old.png').flush({files: [photo]});
    expect(late.cancelled).toBe(true);
    expect(host.textContent).not.toContain("not ready yet");
    render();
    expect(host.textContent).toContain('There is no file at knowledge/old.png');
    expect(host.querySelector('img, button')).toBeNull();
    open(photo.path).flush({files: [photo]});
    http.expectOne(base + '/files/knowledge/Tea%20%232.png').flush(null, {status: 404, statusText: 'Gone'});
    render();
    expect(host.textContent).toContain('There is no file at ' + photo.path);
  });

  it('looks up missing details by path and ignores another version of the same file', () => {
    const {open, render, host} = detail();
    const {version, size, path, kind, links} = pdf;
    open(path).flush({files: [{version, size, path, kind, links}]});
    const req = http.expectOne(search);
    expect(req.request.body).toMatchObject({query: 'plan.pdf', bases: ['garden'], mode: 'exact', kind: ['file']});
    req.flush({hits: [], files: [photo, pdf]});
    render();
    expect(host.textContent).toContain('27 Dec 2026');
    expect(host.textContent).toContain('application/pdf');
    open(photo.path).flush({files: [{version: 'new', size, path: photo.path, kind, links}]});
    http.expectOne(search).flush({hits: [], files: [photo]});
    http.expectOne(base + '/files/knowledge/Tea%20%232.png').flush(png());
    render();
    expect(host.textContent).not.toContain('27 Dec 2026');
    expect(host.querySelector('img')).toBeTruthy();
  });

  it('downloads other files only on request, and keeps missing dates honest', () => {
    const {open, render, host} = detail();
    open(pdf.path).flush({files: [{...pdf, modified_at: null}]});
    render();
    expect(host.textContent).toContain('application/pdf');
    expect(host.textContent).toContain('2.5 MB');
    expect(host.textContent).toContain(en.knowledge.unknownValue);
    http.expectNone(() => true);
    const click = vi.spyOn(HTMLAnchorElement.prototype, 'click').mockImplementation(() => {});
    host.querySelector('button')!.click();
    http.expectOne(base + '/files/knowledge/plan.pdf').flush(new Blob(['plan'], {type: 'application/pdf'}));
    expect(click.mock.instances[0].download).toBe('plan.pdf');
  });
});
