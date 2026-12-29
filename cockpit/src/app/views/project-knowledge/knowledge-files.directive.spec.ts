import {provideRouter} from '@angular/router';
import {provideHttpClient, withInterceptors} from '@angular/common/http';
import {HttpTestingController, provideHttpClientTesting} from '@angular/common/http/testing';
import {Component, signal} from '@angular/core';
import {ComponentFixture, TestBed} from '@angular/core/testing';
import {TranslocoTestingModule} from '@jsverse/transloco';
import {MARKED_EXTENSIONS, MarkdownComponent, SANITIZE, provideMarkdown} from 'ngx-markdown';
import {afterEach, beforeEach, describe, expect, it, vi} from 'vitest';
import en from '../../../assets/i18n/en.json';
import {environment} from '../../core/environment';
import {authInterceptor} from '../../core/interceptors/auth.interceptor';
import {externalImageExtension} from '../../core/markdown/external-image-extension';
import {markdownLinkExtension} from '../../core/markdown/link-extension';
import {sanitizeMarkdownHtml} from '../../core/markdown/markdown-sanitizer';
import {KnowledgeTarget} from '../../core/models/knowledge.model';
import {SessionService} from '../../core/services/session.service';
import {AppButtonComponent} from '../../ui/button';
import {ExternalImageDirective} from '../../ui/external-image';
import {AppIconComponent} from '../../ui/icon';
import {KnowledgeFilesDirective} from './knowledge-files.directive';

@Component({
  imports: [MarkdownComponent, ExternalImageDirective, KnowledgeFilesDirective],
  template: '<markdown [data]="note().body" appKnowledgeFiles="garden" [filesSupported]="filesSupported()" [knowledgeNote]="note()" />',
})
class Host {
  readonly filesSupported = signal(true);
  readonly note = signal({id: 'soup', body: ''});
}

const base = environment.apiUrl + '/knowledge/bases/garden';
const files = base + '/files/knowledge/';
const targets = base + '/notes/soup?include=targets';
const png = () => new Blob(['bowl'], {type: 'image/png; charset=utf-8'});

function file(ref: string, options: Partial<KnowledgeTarget> = {}): KnowledgeTarget {
  return {ref, path: 'knowledge/' + ref, markdown: true, embed: true, kind: 'file',
    size: 4, id: null, version: 'v', ...options};
}

describe('KnowledgeFilesDirective', () => {
  let http: HttpTestingController;
  let fixture: ComponentFixture<Host>;
  let root: HTMLElement;
  const create = vi.fn((_blob: Blob) => 'blob:picture');
  const revoke = vi.fn();
  const clicks: HTMLAnchorElement[] = [];

  beforeEach(() => {
    vi.stubGlobal('URL', class extends URL {
      static override createObjectURL = create;
      static override revokeObjectURL = revoke;
    });
    vi.spyOn(HTMLAnchorElement.prototype, 'click').mockImplementation(function(this: HTMLAnchorElement) {
      clicks.push(this);
    });
    // Vitest's JIT compiler needs the button output declared in the component metadata.
    TestBed.configureTestingModule({
      imports: [Host, TranslocoTestingModule.forRoot({
        langs: {en}, translocoConfig: {availableLangs: ['en'], defaultLang: 'en'}, preloadLangs: true,
      })],
      providers: [
        provideRouter([]),
        provideHttpClient(withInterceptors([authInterceptor])),
        provideHttpClientTesting(),
        {provide: SessionService, useValue: {}},
        provideMarkdown({
          markedExtensions: [externalImageExtension(), markdownLinkExtension()]
            .map(useValue => ({provide: MARKED_EXTENSIONS, multi: true, useValue})),
          sanitize: {provide: SANITIZE, useValue: sanitizeMarkdownHtml},
        }),
      ],
    }).overrideComponent(AppButtonComponent, {set: {styleUrl: undefined, outputs: ['clicked']}})
      .overrideComponent(AppIconComponent, {set: {styleUrl: undefined}});
    http = TestBed.inject(HttpTestingController);
    fixture = TestBed.createComponent(Host);
    root = fixture.nativeElement;
  });

  afterEach(() => {
    http.verify();
    TestBed.resetTestingModule();
    vi.restoreAllMocks();
    vi.unstubAllGlobals();
    vi.clearAllMocks();
    clicks.length = 0;
  });

  async function render(content: string, id = 'soup') {
    fixture.componentInstance.note.set({id, body: content});
    fixture.detectChanges();
    await fixture.whenStable();
    fixture.detectChanges();
    const req = http.expectOne(base + '/notes/' + id + '?include=targets');
    expect(req.request.method).toBe('GET');
    expect(req.request.withCredentials).toBe(true);
    return req;
  }

  it('uses the resolved path once, with credentials, preserving each label and width', async () => {
    const req = await render('![Bowl|300](<../Bö wl.png>) and ![[bowl.png|160]]');
    expect(root.querySelector('[role=status]')?.textContent).toContain('Loading picture');
    const path = 'knowledge/pics/Bö wl & 10% #1.png';
    req.flush({targets: [
      file('../Bö wl.png', {path}), file('bowl.png', {markdown: false, path}),
    ]});
    const picture = http.expectOne(files + 'pics/B%C3%B6%20wl%20%26%2010%25%20%231.png');
    expect(picture.request.withCredentials).toBe(true);
    expect(picture.request.responseType).toBe('blob');
    picture.flush(png());
    fixture.detectChanges();
    expect(create).toHaveBeenCalledOnce();
    expect(create.mock.calls[0][0].type).toBe('image/png');
    expect(Array.from(root.querySelectorAll('img'), img => img.alt)).toEqual(['Bowl', 'Bö wl & 10% #1.png']);
    const pictures = root.querySelectorAll<HTMLAnchorElement>('a:has(img)');
    expect(pictures).toHaveLength(2);
    for (const link of pictures) {
      expect(link.href).toBe('blob:picture');
      expect(link.target).toBe('_blank');
      expect(link.rel).toContain('noopener');
    }
    const details = root.querySelectorAll<HTMLAnchorElement>('a.details');
    expect(details).toHaveLength(2);
    for (const link of details) {
      expect(link.textContent).toContain('File details');
      expect(link.pathname).toBe('/projects/garden');
      expect(Object.fromEntries(new URL(link.href).searchParams)).toEqual({tab: 'knowledge', file: path});
    }
    expect(Array.from(root.querySelectorAll<HTMLElement>('.picture'),
      el => el.style.getPropertyValue('--picture-width'))).toEqual(['300px', '160px']);
    fixture.destroy();
    expect(revoke).toHaveBeenCalledExactlyOnceWith('blob:picture');
  });

  it.each([{version: 'v1', path: 'knowledge/soup.md'}, {version: 'v2', path: 'knowledge/old/soup.md'}])(
    'does not use inline targets from another revision or path %o', async stale => {
      const current = {id: 'soup', body: '[[mint]]', version: 'v2', path: 'knowledge/soup.md', index: {text: 'pending'}};
      fixture.componentInstance.note.set(current);
      fixture.detectChanges();
      await fixture.whenStable();
      http.expectOne(targets).flush({...stale, targets: [
        file('mint', {kind: 'note', id: 'old', embed: false, markdown: false}),
      ]});
      fixture.detectChanges();
      expect(root.textContent).toContain('mint');
      expect(root.querySelector('a, .missing, button')).toBeNull();
    });

  it('keeps the picture and object URL when only note metadata changes', async () => {
    const req = await render('![Bowl](bowl.png)');
    req.flush({targets: [file('bowl.png')]});
    http.expectOne(files + 'bowl.png').flush(png());
    fixture.detectChanges();
    const img = root.querySelector('img');
    fixture.componentInstance.note.update(note => ({...note, status: 'resolved'}));
    fixture.detectChanges();
    await fixture.whenStable();
    expect(root.querySelector('img')).toBe(img);
    expect(revoke).not.toHaveBeenCalled();
    http.expectNone(() => true);
  });

  it('keeps labels without per-link retries when an older base lacks targets', async () => {
    fixture.componentInstance.filesSupported.set(false);
    const req = await render('[[mint|Fresh mint]] ![Bowl](bowl.png) [[list.pdf]]');
    req.flush({}, {status: 422, statusText: 'Unknown include'});
    fixture.detectChanges();
    expect(Array.from(root.querySelectorAll('.unavailable'), el => el.textContent))
      .toEqual(['Fresh mint', 'Bowl', 'list.pdf']);
    expect(root.querySelector('button, a, img, .missing')).toBeNull();
    http.expectNone(() => true);
  });

  it('shows the text and retries target lookup without replacing the note or loading the web', async () => {
    const req = await render('Serve warm. ![[bowl.png]] ![Web](https://images.example/web.png)');
    req.flush(null, {status: 503, statusText: 'Busy'});
    fixture.detectChanges();
    expect(root.textContent).toContain('Serve warm.');
    expect(root.textContent).toContain('This picture could not be loaded');
    expect(root.querySelector('.external-image-card')?.textContent).toContain('https://images.example');
    http.expectNone(() => true);
    root.querySelector<HTMLButtonElement>('.notice button')!.click();
    http.expectOne(targets).flush({targets: [file('bowl.png', {markdown: false})]});
    http.expectOne(files + 'bowl.png').flush(png());
    fixture.detectChanges();
    expect(root.querySelector('img')?.src).toBe('blob:picture');
    expect(root.querySelector('.external-image-card')).toBeTruthy();
  });

  it('scrolls Markdown and wiki heading links within this note using generated ids', async () => {
    const req = await render('[See](#Pan) [[#Pan]] [[soup#Pan]] [[herbs#Pan]]\n\n## Pan\n\n## Pan');
    req.flush({targets: ['soup', 'herbs'].map(id => file(id, {kind: 'note', id, embed: false, markdown: false}))});
    fixture.detectChanges();
    const [pan, other] = root.querySelectorAll('h2');
    expect(pan.id).toBeTruthy();
    expect(pan.id).not.toContain('Pan');
    expect(other.id).not.toBe(pan.id);
    pan.scrollIntoView = vi.fn();
    const links = root.querySelectorAll('a');
    expect(links).toHaveLength(4);
    for (const a of Array.from(links).slice(0, 3)) {
      expect(a.hash).toBe('#' + pan.id);
      expect(a.dispatchEvent(new MouseEvent('click', {cancelable: true, bubbles: true}))).toBe(false);
    }
    expect(pan.scrollIntoView).toHaveBeenCalledTimes(3);
    expect(links[3].href).toContain('note=herbs');
  });

  it('opens wiki and Markdown links by resolved id and marks an unresolved note', async () => {
    const req = await render('[[soup]] [[soup|Lunch]] [Recipe](bowl.md) [[gone]]');
    req.flush({targets: [file('soup', {kind: 'note', id: 'peas', embed: false, markdown: false}),
      file('bowl.md', {kind: 'note', id: 'peas', embed: false}), file('gone', {kind: null, embed: false, markdown: false})]});
    fixture.detectChanges();
    const links = Array.from(root.querySelectorAll('a'));
    expect(links.map(a => a.textContent?.trim())).toEqual(['soup', 'Lunch', 'Recipe']);
    for (const link of links) expect(link.getAttribute('href')).toBe('/projects/garden?tab=knowledge&note=peas');
    const missing = root.querySelector('.missing')!;
    expect(missing.getAttribute('title')).toBe('There is no such note');
    expect(missing.textContent).toContain('There is no such note');
  });

  it('leaves code and note references alone and distinguishes missing from failed', async () => {
    const req = await render([
      '[[soup]] ![Gone](gone.png) ![Failed](bowl.png)',
      '`![[bowl.png]]`',
      '~~~\n![Bowl](bowl.png)\n~~~',
    ].join('\n\n'));
    req.flush({targets: [
      file('soup', {kind: 'note', id: 'soup', embed: false, markdown: false}),
      file('gone.png', {kind: null, path: null, version: null, size: null}), file('bowl.png'),
    ]});
    http.expectOne(files + 'bowl.png').flush(null, {status: 503, statusText: 'Busy'});
    fixture.detectChanges();
    expect(root.textContent).toContain('soup');
    expect(root.querySelectorAll('.notice')).toHaveLength(2);
    expect(root.textContent).toContain('This picture is not in the knowledge base');
    expect(root.querySelector('button')?.textContent).toContain('Try again');
    root.querySelector('button')!.click();
    http.expectOne(files + 'bowl.png').flush(png());
    fixture.detectChanges();
    root.querySelector('img')!.dispatchEvent(new Event('error'));
    fixture.detectChanges();
    expect(revoke).toHaveBeenCalledOnce();
    expect(root.textContent).toContain('This picture could not be loaded');
  });

  it('downloads a non-raster response only on click under its file name and an inert type', async () => {
    const req = await render('![Bowl](bowl.png)');
    req.flush({targets: [file('bowl.png', {path: 'knowledge/pics/bowl.svg'})]});
    http.expectOne(files + 'pics/bowl.svg').flush(new Blob(['<svg/>'], {type: 'image/svg+xml'}));
    fixture.detectChanges();
    expect(root.querySelector('img, svg, a[href^="blob:"]')).toBeNull();
    expect(root.textContent).toContain('bowl.svg');
    expect(root.textContent).toContain('cannot be shown here');
    expect(create).not.toHaveBeenCalled();
    root.querySelector('button')!.click();
    expect(create.mock.calls[0][0].type).toBe('application/octet-stream');
    expect(clicks.map(a => a.download)).toEqual(['bowl.svg']);
    fixture.destroy();
    expect(revoke).toHaveBeenCalledExactlyOnceWith('blob:picture');
  });

  it('releases a picture on a new render and treats a deleted file as missing', async () => {
    const req = await render('![[bowl]]');
    req.flush({targets: [file('bowl', {markdown: false})]});
    http.expectOne(files + 'bowl').flush(new Blob(['bowl'], {type: 'image/avif'}));
    fixture.detectChanges();
    expect(create.mock.calls[0][0].type).toBe('image/avif');
    expect(root.querySelector('img')?.alt).toBe('bowl');

    const other = await render('![](gone.png)', 'salad');
    expect(revoke).toHaveBeenCalledExactlyOnceWith('blob:picture');
    other.flush({targets: [file('gone.png')]});
    http.expectOne(files + 'gone.png').flush(null, {status: 404, statusText: 'Missing'});
    fixture.detectChanges();
    expect(root.textContent).toContain('This picture is not in the knowledge base');
    expect(root.querySelector('img, button')).toBeNull();
  });

  it('downloads Markdown and wiki links only on click with the correct form and fragment', async () => {
    const req = await render('[Report](../files/list.pdf#page=3) [[list.pdf|List]] [List](list.pdf)');
    req.flush({targets: [
      file('../files/list.pdf', {path: 'knowledge/files/list.pdf', embed: false}),
      file('list.pdf', {path: 'knowledge/wiki/list.pdf', embed: false, markdown: false}),
      file('list.pdf', {embed: false}),
    ]});
    fixture.detectChanges();
    http.expectNone(() => true);
    const buttons = root.querySelectorAll('button');
    expect(buttons).toHaveLength(3);
    expect(buttons[0].textContent).toContain('Report');
    for (const [index, path] of ['files/list.pdf', 'wiki/list.pdf', 'list.pdf'].entries()) {
      buttons[index].click();
      const download = http.expectOne(files + path);
      expect(download.request.withCredentials).toBe(true);
      download.flush(new Blob(['report'], {type: 'application/pdf'}));
    }
    expect(clicks.map(a => a.download)).toEqual(['list.pdf', 'list.pdf', 'list.pdf']);
  });

  it('shares an in-flight picture with a download of the same path', async () => {
    const req = await render('![](bowl.png) [Save](bowl.png)');
    req.flush({targets: [file('bowl.png'), file('bowl.png', {embed: false})]});
    fixture.detectChanges();
    root.querySelector('button')!.click();
    expect(clicks).toHaveLength(0);
    http.expectOne(files + 'bowl.png').flush(png());
    fixture.detectChanges();
    expect(clicks[0].download).toBe('bowl.png');
    expect(clicks[0].href).toBe(root.querySelector('img')?.src);
    expect(create).toHaveBeenCalledOnce();
  });

  it('defers distant pictures, limits requests to three and cancels work on re-render', async () => {
    const observed = new Set<Element>();
    let show: () => void;
    vi.stubGlobal('IntersectionObserver', class {
      constructor(cb: (entries: {target: Element; isIntersecting: boolean}[]) => void) {
        show = () => cb([...observed].map(target => ({target, isIntersecting: true})));
      }
      observe(el: Element) { observed.add(el); }
      unobserve(el: Element) { observed.delete(el); }
      disconnect() { observed.clear(); }
    });
    const paths = ['a.png', 'b.png', 'c.png', 'd.png', 'e.png'];
    const content = paths.map(p => `![](${p})`).join(' ');
    const req = await render(content);
    req.flush({targets: paths.map(p => file(p))});
    expect(observed.size).toBe(5);
    http.expectNone(() => true);
    show!();
    const first = http.match(() => true);
    expect(first).toHaveLength(3);
    first[0].flush(png());
    const fourth = http.expectOne(files + 'd.png');
    const other = await render(content, 'garden');
    expect(first[1].cancelled && first[2].cancelled && fourth.cancelled).toBe(true);
    expect(revoke).toHaveBeenCalledExactlyOnceWith('blob:picture');
    fixture.destroy();
    expect(other.cancelled).toBe(true);
  });

  it('cannot request a path that escapes knowledge, even from a malformed target', async () => {
    const req = await render('![](x.png) ![](y.png)');
    req.flush({targets: [
      file('x.png', {path: 'knowledge/../memory/x.png'}),
      file('y.png', {path: 'memory/y.png'}),
    ]});
    fixture.detectChanges();
    expect(root.textContent).toContain('could not be loaded');
    http.expectNone(() => true);
  });
});
