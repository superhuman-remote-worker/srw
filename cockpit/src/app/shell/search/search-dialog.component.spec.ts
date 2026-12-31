import {readFileSync} from 'node:fs';
import {CUSTOM_ELEMENTS_SCHEMA, Pipe, PipeTransform, computed, signal} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {NavigationStart, Router} from '@angular/router';
import {DefaultTranspiler, TranslocoService} from '@jsverse/transloco';
import {Subject} from 'rxjs';
import {afterEach, beforeEach, describe, expect, it, vi} from 'vitest';
import {SearchTargetService} from '../../core/services/search-target.service';
import {ViewportService} from '../../core/services/viewport.service';
import {SearchDialogComponent} from './search-dialog.component';
import {SearchDialogService} from './search-dialog.service';
import {type ResultGroup, type ResultRow, SearchResults} from './search-results';

@Pipe({name: 'transloco', standalone: true})
class TestTranslocoPipe implements PipeTransform {
  transform(key: string): string { return key; }
}
@Pipe({name: 'translocoDate', standalone: true})
class TestDatePipe implements PipeTransform {
  transform(value: string): string { return value.slice(0, 10); }
}

const TEMPLATE = readFileSync('src/app/shell/search/search-dialog.component.html', 'utf8');

const row = (key: string, over: Partial<ResultRow> = {}): ResultRow => ({
  key, icon: 'chat_bubble_outline', href: `/sessions/${key}`, title: [{text: key, hit: false}],
  passage: null, detail: null, person: null, date: '2026-12-01T10:00:00Z', target: null, ...over,
});
const group = (over: Partial<ResultGroup>): ResultGroup =>
  ({id: 'own', rows: [], failed: null, action: null, tooMany: false, ...over});

describe('SearchDialogComponent', () => {
  let groups: ReturnType<typeof signal<ResultGroup[]>>;
  let active: ReturnType<typeof signal<string | null>>;
  let results: Record<string, ReturnType<typeof vi.fn>>;
  let router: {events: Subject<unknown>; navigateByUrl: ReturnType<typeof vi.fn>};
  let hand: ReturnType<typeof vi.fn>;
  const mobile = signal(false);
  const query = signal('text');
  const nothingFound = signal(false);
  let translate: (key: string, params?: Record<string, unknown>) => string;

  function mount() {
    groups = signal<ResultGroup[]>([group({rows: [row('a'), row('b')]})]);
    active = signal<string | null>('a');
    results = {start: vi.fn(), stop: vi.fn(), type: vi.fn(), askNow: vi.fn(), act: vi.fn(), move: vi.fn(),
      select: vi.fn((key: string) => active.set(key))};
    router = {events: new Subject(), navigateByUrl: vi.fn()};
    hand = vi.fn();
    mobile.set(false);
    query.set('text');
    nothingFound.set(false);
    translate = (key) => key;
    TestBed.configureTestingModule({
      providers: [
        {provide: Router, useValue: router},
        {provide: ViewportService, useValue: {isMobile: mobile}},
        {provide: TranslocoService, useValue: {translate: (key: string, params?: Record<string, unknown>) => translate(key, params)}},
        {provide: SearchTargetService, useValue: {hand}},
      ],
    });
    TestBed.overrideComponent(SearchDialogComponent, {
      set: {
        template: TEMPLATE, templateUrl: undefined, styleUrl: undefined, styles: [],
        imports: [TestTranslocoPipe, TestDatePipe], schemas: [CUSTOM_ELEMENTS_SCHEMA],
        providers: [{provide: SearchResults, useValue: {
          ...results, groups, activeKey: active, text: signal(''), query, busy: signal(false),
          nothingFound,
          count: computed(() => groups().flatMap((g) => g.rows).length),
          keys: computed(() => groups().flatMap((g) => [...g.rows.map((r) => r.key), ...(g.action ? [g.action.key] : [])])),
          activeRow: computed(() => groups().flatMap((g) => g.rows).find((r) => r.key === active()) ?? null),
        }}],
      },
    });
    const fixture = TestBed.createComponent(SearchDialogComponent);
    document.body.append(fixture.nativeElement);
    fixture.detectChanges();
    const root = fixture.nativeElement as HTMLElement;
    const field = () => root.querySelector('input');
    const open = () => {
      TestBed.inject(SearchDialogService).open();
      fixture.detectChanges();
    };
    const press = (key: string, init: KeyboardEventInit = {}, target: Element | Document = field() ?? document) => {
      const event = new KeyboardEvent('keydown', {key, bubbles: true, cancelable: true, ...init});
      target.dispatchEvent(event);
      fixture.detectChanges();
      return event;
    };
    return {fixture, root, field, open, press};
  }

  beforeEach(() => TestBed.resetTestingModule());
  afterEach(() => {
    document.body.replaceChildren();
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
  });

  describe('opening', () => {
    it('focuses the field at once, and the list comes after that', () => {
      const {fixture, root, field} = mount();
      TestBed.inject(SearchDialogService).open();
      // Inside the call that opened it: an iPhone shows its keyboard for nothing later.
      expect(document.activeElement).toBe(field());
      expect(root.querySelector('[role="listbox"]')).toBeNull();
      fixture.detectChanges();
      expect(root.querySelectorAll('[role="option"]')).toHaveLength(2);
      expect(results['start']).toHaveBeenCalledOnce();
    });

    it('Ctrl K opens it from anywhere, also from a text field, and takes the key from the browser', () => {
      const {field, press} = mount();
      const elsewhere = document.body.appendChild(document.createElement('textarea'));
      const event = press('k', {ctrlKey: true}, elsewhere);
      expect(event.defaultPrevented).toBe(true);
      expect(document.activeElement).toBe(field());
    });

    it('Ctrl K again selects the text instead of starting over', () => {
      const {field, open, press} = mount();
      open();
      field()!.value = 'invoice';
      const event = press('k', {ctrlKey: true});
      expect(event.defaultPrevented).toBe(true);
      expect(field()!.selectionEnd).toBe(7);
      expect(results['start']).toHaveBeenCalledOnce();
    });

    it('leaves the key to another open dialog, to the code editor and to whoever took it', () => {
      const {field, press} = mount();
      const other = document.body.appendChild(document.createElement('div'));
      other.setAttribute('aria-modal', 'true');
      expect(press('k', {ctrlKey: true}, document).defaultPrevented).toBe(false);
      other.remove();

      const editor = document.body.appendChild(document.createElement('div'));
      editor.className = 'monaco-editor';
      const inner = editor.appendChild(document.createElement('textarea'));
      expect(press('k', {ctrlKey: true}, inner).defaultPrevented).toBe(false);

      const browser = document.body.appendChild(document.createElement('canvas'));
      browser.addEventListener('keydown', (event) => event.preventDefault());
      press('k', {ctrlKey: true}, browser);
      expect(field()).toBeNull();

      press('k', {ctrlKey: true, shiftKey: true}, document);
      press('k', {}, document);
      expect(field()).toBeNull();
    });
  });

  describe('the keys', () => {
    it('never reach the page below', () => {
      const {open, press} = mount();
      const below = vi.fn();
      document.addEventListener('keydown', below);
      for (const key of ['j', 'ArrowDown', 'Enter', 'Escape']) {
        open();
        press(key);
      }
      document.removeEventListener('keydown', below);
      expect(below).not.toHaveBeenCalled();
    });

    it('Up and Down move the selection and not the text cursor; with Shift they stay with the text', () => {
      const {open, press} = mount();
      open();
      expect(press('ArrowDown').defaultPrevented).toBe(true);
      expect(press('ArrowUp').defaultPrevented).toBe(true);
      expect(press('ArrowDown', {shiftKey: true}).defaultPrevented).toBe(false);
      expect(press('ArrowLeft').defaultPrevented).toBe(false);
      expect(results['move'].mock.calls).toEqual([[1], [-1]]);
    });

    it('Enter opens the selected session at its message and leaves the focus to it', () => {
      const {fixture, field, root, open, press} = mount();
      const target = {threadId: 'b', messageId: 'm', turnNumber: 2, words: ['invoice']};
      groups.set([group({rows: [row('a'), row('b', {target, href: '/sessions/b?message=m&turn=2'})]})]);
      active.set('b');
      open();
      hand.mockImplementation(() => expect(router.navigateByUrl).not.toHaveBeenCalled());
      press('Enter');
      expect(hand).toHaveBeenCalledExactlyOnceWith(target);
      expect(router.navigateByUrl).toHaveBeenCalledExactlyOnceWith('/sessions/b?message=m&turn=2');
      expect(field()).toBeNull();
      expect((root.querySelector('app-dialog') as unknown as {returnFocus: boolean}).returnFocus).toBe(false);
      expect(fixture.componentInstance['shown']()).toBe(false);
    });

    it('Ctrl Enter opens a new tab and stays', () => {
      const {field, open, press} = mount();
      const tab = vi.spyOn(window, 'open').mockReturnValue(null);
      open();
      press('Enter', {ctrlKey: true});
      expect(tab).toHaveBeenCalledExactlyOnceWith('/sessions/a', '_blank', 'noopener');
      expect(router.navigateByUrl).not.toHaveBeenCalled();
      expect(field()).not.toBeNull();
    });

    it('Enter runs Show more, and without a selection it asks at once', () => {
      const {open, press} = mount();
      groups.set([group({rows: [row('a')], action: {key: 'more:own', kind: 'more', busy: false}})]);
      active.set('more:own');
      open();
      press('Enter');
      expect(results['act']).toHaveBeenCalledExactlyOnceWith('more:own');
      active.set(null);
      press('Enter');
      expect(results['askNow']).toHaveBeenCalledOnce();
      expect(router.navigateByUrl).not.toHaveBeenCalled();
    });

    it('Enter on the close button is the button\'s', () => {
      const {root, open, press} = mount();
      open();
      expect(press('Enter', {}, root.querySelector('button.close')!).defaultPrevented).toBe(false);
      expect(router.navigateByUrl).not.toHaveBeenCalled();
    });

    it('does nothing while an input method composes', () => {
      const {field, open, press} = mount();
      open();
      press('Enter', {isComposing: true});
      press('Escape', {isComposing: true});
      expect(router.navigateByUrl).not.toHaveBeenCalled();
      expect(field()).not.toBeNull();
    });

    it('Esc closes, gives the focus back and stops the requests', () => {
      const {root, field, open, press} = mount();
      open();
      press('Escape');
      expect(field()).toBeNull();
      expect((root.querySelector('app-dialog') as unknown as {returnFocus: boolean}).returnFocus).toBe(true);
      expect(results['stop']).toHaveBeenCalledOnce();
    });
  });

  describe('the rows', () => {
    it('are links: a plain click opens here, one with Ctrl is the browser\'s', () => {
      const {root, open} = mount();
      open();
      const link = root.querySelector<HTMLAnchorElement>('a.row')!;
      expect(link.getAttribute('href')).toBe('/sessions/a');
      const withCtrl = new MouseEvent('click', {bubbles: true, cancelable: true, ctrlKey: true});
      link.addEventListener('click', (event) => event.ctrlKey && event.preventDefault(), {once: true});
      link.dispatchEvent(withCtrl);
      expect(router.navigateByUrl).not.toHaveBeenCalled();
      link.click();
      expect(router.navigateByUrl).toHaveBeenCalledExactlyOnceWith('/sessions/a');
    });

    it('are selected when the pointer moves, not when they move under it', () => {
      const {root, open} = mount();
      open();
      const second = root.querySelectorAll('a.row')[1];
      second.dispatchEvent(new MouseEvent('mouseenter'));
      expect(results['select']).not.toHaveBeenCalled();
      second.dispatchEvent(new MouseEvent('mousemove', {bubbles: true}));
      expect(results['select']).toHaveBeenCalledExactlyOnceWith('b');
    });

    it('show the words in bold and never as HTML', () => {
      const {root, open} = mount();
      groups.set([group({rows: [row('a', {
        title: [{text: 'An ', hit: false}, {text: 'invoice', hit: true}, {text: ' run', hit: false}],
        passage: [{text: '<img src=x onerror=alert(1)> ', hit: false}, {text: 'invoice', hit: true}],
      })]})]);
      open();
      expect(root.querySelector('.title')!.textContent).toBe('An invoice run');
      expect(Array.from(root.querySelectorAll('mark')).map((m) => m.textContent)).toEqual(['invoice', 'invoice']);
      expect(root.querySelector('img')).toBeNull();
      expect(root.querySelector('.passage')!.textContent).toBe('<img src=x onerror=alert(1)> invoice');
    });

    it('the field names the selected row to a screen reader', () => {
      const {root, field, open} = mount();
      open();
      const id = field()!.getAttribute('aria-activedescendant')!;
      expect(document.getElementById(id)).toBe(root.querySelector('a.row'));
      expect(root.querySelector('a.row')!.getAttribute('aria-selected')).toBe('true');
      expect(field()!.getAttribute('aria-controls')).toBe(root.querySelector('[role="listbox"]')!.id);
      expect(root.querySelector('[role="status"]')!.textContent).toBe('search.count');
    });

    it.each(['{{text}}', '{{ .Values.image }}', '$& $1', 'plain'])('nothing found names the text as it was typed: %s', (text) => {
      const {root, open} = mount();
      const transpiler = TestBed.runInInjectionContext(() => new DefaultTranspiler());
      let rounds = 0;
      translate = (key, params = {}) => {
        // Transloco fills in placeholders until none is left; `{{text}}` as the text never ends.
        if (String(params['text'] ?? '').includes('{{') || ++rounds > 50) throw new Error('would never return');
        return key === 'search.nothing'
          ? String(transpiler.transpile({value: 'Nothing for “{{text}}”', params, translation: {}, key}))
          : key;
      };
      groups.set([]);
      query.set(text);
      nothingFound.set(true);
      open();
      expect(root.querySelector('.empty')!.textContent).toBe(`Nothing for “${text}”`);
      expect(root.querySelector('[role="status"]')!.textContent).toBe(`Nothing for “${text}”`);
    });

    it('a failed group says so in the row that tries again', () => {
      const {root, open} = mount();
      groups.set([group({failed: 'slow', action: {key: 'retry:own', kind: 'retry', busy: false}})]);
      open();
      const retry = root.querySelector<HTMLElement>('.action')!;
      expect(retry.textContent).toContain('search.tooSlow');
      retry.click();
      expect(results['act']).toHaveBeenCalledExactlyOnceWith('retry:own');
    });
  });

  describe('closing by other ways', () => {
    it('the browser\'s Back closes it, any other navigation does not', () => {
      const {fixture, field, open} = mount();
      open();
      router.events.next(new NavigationStart(1, '/x', 'imperative'));
      fixture.detectChanges();
      expect(field()).not.toBeNull();
      router.events.next(new NavigationStart(2, '/x', 'popstate'));
      fixture.detectChanges();
      expect(field()).toBeNull();
    });

    it('Android\'s back button closes it where the browser can tell', () => {
      const watchers: (EventTarget & {destroy: ReturnType<typeof vi.fn>})[] = [];
      vi.stubGlobal('CloseWatcher', class extends EventTarget {
        destroy = vi.fn();
        constructor() {
          super();
          watchers.push(this as never);
        }
      });
      const {fixture, field, open} = mount();
      open();
      watchers[0].dispatchEvent(new Event('close'));
      fixture.detectChanges();
      expect(field()).toBeNull();
      expect(watchers[0].destroy).toHaveBeenCalledOnce();
    });

    it('scrolling the results with a finger puts the phone\'s keyboard away', () => {
      const {root, field, open} = mount();
      open();
      const list = root.querySelector('[role="listbox"]')!;
      const cancel = (pointerType: string) =>
        list.dispatchEvent(Object.assign(new Event('pointercancel'), {pointerType}));
      cancel('mouse');
      expect(document.activeElement).toBe(field());
      cancel('touch');
      expect(document.activeElement).not.toBe(field());
    });
  });
});
