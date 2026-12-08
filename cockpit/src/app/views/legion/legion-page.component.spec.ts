import {afterEach, beforeAll, describe, expect, it, vi} from 'vitest';
import {
  Component,
  EventEmitter,
  Input,
  Output,
  type TemplateRef,
  signal,
  ɵresolveComponentResources,
} from '@angular/core';
import {NgTemplateOutlet} from '@angular/common';
import {TestBed} from '@angular/core/testing';
import {HttpClient, type HttpParams} from '@angular/common/http';
import {provideRouter} from '@angular/router';
import {RouterTestingHarness} from '@angular/router/testing';
import {TranslocoService, TranslocoTestingModule} from '@jsverse/transloco';
import {Subject} from 'rxjs';
import en from '../../../assets/i18n/en.json';
import fixture from '../../core/models/fixtures/legion.json';
import type {LegionCentury, LegionRead} from '../../core/models/legion.model';
import {LegionService} from '../../core/services/legion.service';
import {SettingsService} from '../../core/services/settings.service';
import {SidebarService} from '../../core/services/sidebar.service';
import {ViewModeService} from '../../core/services/view-mode.service';
import {LegionComponent} from './legion.component';
import {LegionPageComponent} from './legion-page.component';

const READ = fixture as unknown as LegionRead;
const PLATFORM = '22222222-2222-4222-8222-000000000001';
const BOB = '22222222-2222-4222-8222-000000000004';
const UNSEEN = '22222222-2222-4222-8222-0000000000ff';

function century(key: string): LegionCentury {
  return READ.centuries.find((c) => (c.project_id ?? 'none') === key)!;
}

/** A frame's own list read, as `project=<key>&dots=200` answers. */
function listRead(key: string, patch: Partial<LegionCentury> = {}): LegionRead {
  return {...READ, centuries: [{...century(key), ...patch}]};
}

/**
 * `app-legion` stand-in. This vitest pipeline drops signal-input metadata, so
 * the real component would never receive the page's bindings; the stand-in
 * takes them as `@Input`s and draws, per frame, the box the real one draws
 * (`data-frame`, `frame--wide`) with the page's frameExtra in it, and a `+N`
 * that asks for the frame's list.
 */
@Component({
  selector: 'app-legion',
  standalone: true,
  imports: [NgTemplateOutlet],
  template: `
    @for (century of read.centuries; track $index) {
      @let key = century.project_id ?? 'none';
      <div class="frame" [attr.data-frame]="key" [class.frame--wide]="wideFrames.includes(key)">
        <button type="button" class="plus" (click)="frameListRequested.emit(key)">+N</button>
        @if (frameExtra) {
          <ng-container *ngTemplateOutlet="frameExtra; context: {$implicit: century, key: key}" />
        }
      </div>
    }
  `,
})
class LegionStub {
  @Input() read!: LegionRead;
  @Input() mode = 'landing';
  @Input() frameExtra: TemplateRef<unknown> | null = null;
  @Input() wideFrames: readonly string[] = [];
  @Output() frameListRequested = new EventEmitter<string>();
  @Output() widthMeasured = new EventEmitter<void>();
}

interface Call {
  url: string;
  params: Record<string, string>;
  answer: Subject<unknown>;
}

describe('LegionPageComponent (/legion)', () => {
  let calls: Call[];
  let harness: RouterTestingHarness;

  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });

  afterEach(() => {
    vi.restoreAllMocks();
    TestBed.resetTestingModule();
    document.body.innerHTML = '';
  });

  async function open(url: string): Promise<HTMLElement> {
    calls = [];
    const http = {
      get: (path: string, options: {params: HttpParams}) => {
        const answer = new Subject<unknown>();
        const params = Object.fromEntries(options.params.keys().map((k) => [k, options.params.get(k)!]));
        calls.push({url: path, params, answer});
        return answer.asObservable();
      },
    };
    TestBed.overrideComponent(LegionPageComponent, {set: {styleUrl: undefined, styleUrls: []}});
    TestBed.overrideComponent(LegionPageComponent, {remove: {imports: [LegionComponent]}, add: {imports: [LegionStub]}});
    TestBed.configureTestingModule({
      imports: [
        TranslocoTestingModule.forRoot({langs: {en}, translocoConfig: {availableLangs: ['en'], defaultLang: 'en'}}),
      ],
      providers: [
        provideRouter([{path: 'legion', component: LegionPageComponent}]),
        {provide: HttpClient, useValue: http},
        // The user switched the legion off on the New chat screen: the full
        // view reads anyway, they asked for it.
        {provide: SettingsService, useValue: {preferencesLoad: signal('answered'), preferences: signal({legion_view: false})}},
        {provide: ViewModeService, useValue: {effectiveMode: signal('me')}},
        {provide: SidebarService, useValue: {collapsed: signal(false), expand: () => undefined}},
      ],
    });
    const transloco = TestBed.inject(TranslocoService);
    transloco.setTranslation(en, 'en');
    transloco.setActiveLang('en');
    harness = await RouterTestingHarness.create();
    await harness.navigateByUrl(url, LegionPageComponent);
    harness.detectChanges();
    return harness.routeNativeElement!;
  }

  const pageCalls = () => calls.filter((c) => !('project' in c.params));
  const listCalls = () => calls.filter((c) => 'project' in c.params);
  const text = (el: Element | null) => (el?.textContent ?? '').replace(/\s+/g, ' ').trim();
  const frame = (page: HTMLElement, key: string) => page.querySelector<HTMLElement>(`[data-frame="${key}"]`)!;
  const toggle = (page: HTMLElement, key: string) => frame(page, key).querySelector<HTMLButtonElement>('.list-toggle')!;
  const stub = () => harness.routeDebugElement!.query((d) => d.componentInstance instanceof LegionStub).componentInstance as LegionStub;

  function answer(call: Call, body: unknown): void {
    call.answer.next(body);
    call.answer.complete();
    harness.detectChanges();
  }

  async function openWithRead(url = '/legion'): Promise<HTMLElement> {
    const page = await open(url);
    answer(pageCalls()[0], READ);
    return page;
  }

  describe('the read', () => {
    it('reads every frame with 13 dots a frame, whatever the user’s legion switch says', async () => {
      await open('/legion');
      expect(pageCalls()).toHaveLength(1);
      expect(pageCalls()[0].url).toMatch(/\/me\/legion$/);
      expect(pageCalls()[0].params).toEqual({dots: '13'});
    });

    it('draws the full legion with the frames’ extra, and the totals over it', async () => {
      const page = await openWithRead();
      expect(stub().mode).toBe('full');
      expect(stub().read).toBe(READ);
      expect(stub().frameExtra).not.toBeNull();
      expect(text(page.querySelector('h1'))).toBe('Legion');
      expect(text(page.querySelector('.legion-totals'))).toBe(
        '6 projects · 39 units · 8 waiting for you · 7 working · 20 standing by · 4 paused · 3 officers',
      );
    });

    it('says when the read failed, or when the server does not know it', async () => {
      const failed = await open('/legion');
      pageCalls()[0].answer.error(new Error('down'));
      harness.detectChanges();
      expect(text(failed.querySelector('.legion-note'))).toBe(
        'The legion could not be read just now. The page tries again every minute.',
      );
      expect(failed.querySelector('app-legion')).toBeNull();
      TestBed.resetTestingModule();

      const old = await open('/legion');
      const {HttpErrorResponse} = await import('@angular/common/http');
      pageCalls()[0].answer.error(new HttpErrorResponse({status: 404}));
      harness.detectChanges();
      expect(text(old.querySelector('.legion-note'))).toBe('This server does not offer the legion yet.');
    });

    it('shows no totals over an empty legion', async () => {
      const page = await open('/legion');
      answer(pageCalls()[0], {...READ, projects_total: 0, centuries: []});
      expect(page.querySelector('.legion-totals')).toBeNull();
      expect(page.querySelector('app-legion')).not.toBeNull();
    });
  });

  describe("a frame's counts and List toggle", () => {
    it('counts each frame’s units and how many per state, drawn and held back', async () => {
      const page = await openWithRead();
      const platform = frame(page, PLATFORM);
      expect(text(platform.querySelector('.frame-units'))).toBe('18 units');
      expect(text(platform.querySelector('.frame-states'))).toBe(
        '3 waiting for you · 2 working · 12 standing by · 1 paused',
      );
      expect(text(frame(page, 'none').querySelector('.frame-units'))).toBe('2 units');
      expect(page.querySelectorAll('.list-toggle')).toHaveLength(READ.centuries.length);
    });

    it('names its toggle after the frame and says whether the list is open', async () => {
      const page = await openWithRead();
      const button = toggle(page, PLATFORM);
      expect(text(button)).toBe('List');
      expect(button.getAttribute('aria-label')).toBe('Platform as a list');
      expect(button.getAttribute('aria-expanded')).toBe('false');
      expect(button.hasAttribute('aria-controls')).toBe(false);
      expect(toggle(page, 'none').getAttribute('aria-label')).toBe('No project as a list');
    });
  });

  describe("a frame's list", () => {
    it('makes its own read when opened, without touching the page’s', async () => {
      const page = await openWithRead();
      toggle(page, PLATFORM).click();
      harness.detectChanges();
      expect(listCalls()).toHaveLength(1);
      expect(listCalls()[0].params).toEqual({project: PLATFORM, dots: '200'});
      expect(text(frame(page, PLATFORM).querySelector('.list-note'))).toBe('Reading the list…');
      expect(stub().wideFrames).toEqual([PLATFORM]);

      answer(listCalls()[0], listRead(PLATFORM));
      expect(stub().read).toBe(READ);
      expect(pageCalls()).toHaveLength(1);
      const button = toggle(page, PLATFORM);
      expect(button.getAttribute('aria-expanded')).toBe('true');
      const list = page.querySelector(`#${button.getAttribute('aria-controls')}`)!;
      expect(frame(page, PLATFORM).contains(list)).toBe(true);
      expect(list.querySelector('ul')!.getAttribute('aria-label')).toBe('Units of Platform');
    });

    it('draws one row per unit, the officer first, each opening the unit', async () => {
      const page = await openWithRead();
      toggle(page, PLATFORM).click();
      harness.detectChanges();
      answer(listCalls()[0], listRead(PLATFORM));
      const rows = [...frame(page, PLATFORM).querySelectorAll<HTMLAnchorElement>('.list-row')];
      expect(rows).toHaveLength(1 + century(PLATFORM).units.length + 1);
      // The link's text is its name: the title, a (hidden) comma, the line.
      expect(text(rows[0])).toBe('Officer of Platform, Claude Opus 5.5 · awake, working');
      expect(text(rows[1])).toBe(
        'Reranker comparison, Session · DeepSeek V4.1 Flash · waits for your approval, workspace waking up',
      );
      expect(rows[1].getAttribute('href')).toBe('/sessions/00000005-0000-4000-8000-000000000001');
      expect(rows[1].querySelector('.ring')).not.toBeNull();
      const job = rows.find((r) => text(r).startsWith('Fix flaky shard timing'))!;
      expect(job.getAttribute('href')).toBe(
        '/jobs?search=00000003-0000-4000-8000-000000000001&origin=all&job=00000003-0000-4000-8000-000000000001',
      );
    });

    it('ends in "and N more" with a link to the Jobs list for the project when the frame has more', async () => {
      const page = await openWithRead();
      toggle(page, PLATFORM).click();
      toggle(page, 'none').click();
      harness.detectChanges();
      answer(listCalls()[0], listRead(PLATFORM, {more: {count: 1031, by_state: {standing_by: 1031}}}));
      answer(listCalls()[1], listRead('none', {more: {count: 2, by_state: {paused: 2}}}));
      const more = frame(page, PLATFORM).querySelector<HTMLAnchorElement>('.list-more')!;
      expect(text(more)).toBe('and 1,031 more: open the Jobs list');
      expect(more.getAttribute('href')).toBe(`/jobs?project_id=${PLATFORM}&origin=all`);
      expect(frame(page, 'none').querySelector('.list-more')!.getAttribute('href')).toBe(
        '/jobs?project_id=none&origin=all',
      );
    });

    it('has no "more" row when the list holds the whole frame', async () => {
      const page = await openWithRead();
      toggle(page, BOB).click();
      harness.detectChanges();
      answer(listCalls()[0], listRead(BOB));
      expect(frame(page, BOB).querySelectorAll('.list-row')).toHaveLength(3);
      expect(frame(page, BOB).querySelector('.list-more')).toBeNull();
    });

    it('closes with its toggle and stops a read still on its way', async () => {
      const page = await openWithRead();
      toggle(page, PLATFORM).click();
      harness.detectChanges();
      expect(listCalls()[0].answer.observed).toBe(true);
      toggle(page, PLATFORM).click();
      harness.detectChanges();
      expect(listCalls()[0].answer.observed).toBe(false);
      expect(frame(page, PLATFORM).querySelector('.frame-list')).toBeNull();
      expect(toggle(page, PLATFORM).getAttribute('aria-expanded')).toBe('false');
      expect(stub().wideFrames).toEqual([]);
    });

    it('opens from +N (and a tapped frame), once', async () => {
      const page = await openWithRead();
      frame(page, PLATFORM).querySelector<HTMLButtonElement>('.plus')!.click();
      frame(page, PLATFORM).querySelector<HTMLButtonElement>('.plus')!.click();
      harness.detectChanges();
      expect(listCalls().map((c) => c.params['project'])).toEqual([PLATFORM]);
      expect(frame(page, PLATFORM).querySelector('.frame-list')).not.toBeNull();
    });

    it('says when its read failed, and keeps its rows through a refresh that fails', async () => {
      const page = await openWithRead();
      toggle(page, PLATFORM).click();
      toggle(page, BOB).click();
      harness.detectChanges();
      listCalls()[0].answer.error(new Error('down'));
      answer(listCalls()[1], listRead(BOB));
      expect(text(frame(page, PLATFORM).querySelector('.list-note'))).toBe('The list could not be read.');

      // The page reads again (a minute later): the open lists read again too.
      const legion = harness.routeDebugElement!.injector.get(LegionService);
      legion.refresh();
      answer(pageCalls()[1], {...READ});
      expect(listCalls().slice(2).map((c) => c.params['project'])).toEqual([PLATFORM, BOB]);
      listCalls()[3].answer.error(new Error('blip'));
      harness.detectChanges();
      expect(frame(page, BOB).querySelectorAll('.list-row')).toHaveLength(3);
    });

    it("closes, and stops reading, when its frame leaves the page's read", async () => {
      const page = await openWithRead();
      toggle(page, PLATFORM).click();
      toggle(page, BOB).click();
      harness.detectChanges();
      answer(listCalls()[0], listRead(PLATFORM));
      expect(listCalls()[1].answer.observed).toBe(true);
      expect(stub().wideFrames).toEqual([PLATFORM, BOB]);

      // Bob's project is gone from the next read (not visible any more, or empty).
      const legion = harness.routeDebugElement!.injector.get(LegionService);
      legion.refresh();
      answer(pageCalls()[1], {...READ, centuries: READ.centuries.filter((c) => c.project_id !== BOB)});
      expect(listCalls()[1].answer.observed).toBe(false);
      expect(stub().wideFrames).toEqual([PLATFORM]);
      // Only the list still on the page is read again, now and on the next read.
      expect(listCalls().slice(2).map((c) => c.params['project'])).toEqual([PLATFORM]);
      answer(listCalls()[2], listRead(PLATFORM));
      legion.refresh();
      answer(pageCalls()[2], {...READ});
      expect(listCalls().slice(3).map((c) => c.params['project'])).toEqual([PLATFORM]);
      expect(frame(page, BOB).querySelector('.frame-list')).toBeNull();
      expect(toggle(page, BOB).getAttribute('aria-expanded')).toBe('false');
    });

    it('says when nothing stands in the frame any more', async () => {
      const page = await openWithRead();
      toggle(page, BOB).click();
      harness.detectChanges();
      answer(listCalls()[0], {...READ, centuries: []});
      expect(text(frame(page, BOB).querySelector('.list-note'))).toBe('Nothing stands in this frame right now.');
    });
  });

  describe('?project=', () => {
    /** Where the page and the frame stand on screen; the frame's top can move. */
    function placeOnScreen(page: () => HTMLElement | null, key: string, frameTop: () => number): void {
      vi.spyOn(Element.prototype, 'getBoundingClientRect').mockImplementation(function (this: Element) {
        const top = this === page() ? 56 : this.getAttribute('data-frame') === key ? frameTop() : 0;
        return {top, bottom: top, left: 0, right: 0, width: 0, height: 0, x: 0, y: top, toJSON: () => ({})} as DOMRect;
      });
    }

    it("opens that frame's list at once and, once the legion has measured its width, scrolls the frame into view inside the page", async () => {
      let host: HTMLElement | null = null;
      let frameTop = 500;
      placeOnScreen(() => host, PLATFORM, () => frameTop);
      host = await open(`/legion?project=${PLATFORM.toUpperCase()}`);
      // The list's read leaves with the page's, not after it.
      expect(listCalls().map((c) => c.params)).toEqual([{project: PLATFORM, dots: '200'}]);
      expect(host.scrollTop).toBe(0);

      answer(pageCalls()[0], READ);
      expect(stub().wideFrames).toEqual([PLATFORM]);
      // Drawn, but the legion has not measured its width: its columns are a
      // guess, and the frame may still change rows. No scroll yet.
      expect(host.scrollTop).toBe(0);

      // Measured: fewer columns, the frame moved down a row.
      frameTop = 856;
      stub().widthMeasured.emit();
      harness.detectChanges();
      // 856 − 56 − 16 px of margin, in the page's own scroller.
      expect(host.scrollTop).toBe(784);
      answer(listCalls()[0], listRead(PLATFORM));
      expect(frame(host, PLATFORM).querySelectorAll('.list-row').length).toBeGreaterThan(0);

      // Once: a later measurement or read does not scroll the reader back.
      host.scrollTop = 40;
      stub().widthMeasured.emit();
      harness.detectChanges();
      expect(host.scrollTop).toBe(40);
    });

    it('scrolls when the legion measured its width before the frame was drawn', async () => {
      let host: HTMLElement | null = null;
      placeOnScreen(() => host, BOB, () => 400);
      host = await openWithRead();
      stub().widthMeasured.emit();
      harness.detectChanges();
      expect(host.scrollTop).toBe(0);
      await harness.navigateByUrl(`/legion?project=${BOB}`, LegionPageComponent);
      harness.detectChanges();
      expect(host.scrollTop).toBe(400 - 56 - 16);
    });

    it('opens the "No project" frame for none', async () => {
      await open('/legion?project=none');
      expect(listCalls().map((c) => c.params['project'])).toEqual(['none']);
    });

    it('ignores a value that is neither a project id nor none', async () => {
      const page = await open('/legion?project=../me/legion');
      answer(pageCalls()[0], READ);
      expect(listCalls()).toEqual([]);
      expect(page.querySelector('.frame-list')).toBeNull();
      expect(page.scrollTop).toBe(0);
    });

    it('closes the list again when the read holds no such frame', async () => {
      const page = await open(`/legion?project=${UNSEEN}`);
      expect(listCalls()).toHaveLength(1);
      answer(pageCalls()[0], READ);
      expect(listCalls()[0].answer.observed).toBe(false);
      expect(stub().wideFrames).toEqual([]);
      expect(page.querySelector('.frame-list')).toBeNull();
    });

    it('closes it at once when the link comes after the read', async () => {
      await openWithRead();
      await harness.navigateByUrl(`/legion?project=${UNSEEN}`, LegionPageComponent);
      harness.detectChanges();
      expect(listCalls().map((c) => c.params['project'])).toEqual([UNSEEN]);
      expect(listCalls()[0].answer.observed).toBe(false);
      expect(stub().wideFrames).toEqual([]);
    });

    it('opens the frame a later link names, on the same page', async () => {
      await openWithRead(`/legion?project=${PLATFORM}`);
      await harness.navigateByUrl(`/legion?project=${BOB}`, LegionPageComponent);
      harness.detectChanges();
      expect(listCalls().map((c) => c.params['project'])).toEqual([PLATFORM, BOB]);
      expect(stub().wideFrames).toEqual([PLATFORM, BOB]);
    });

    it('opens a frame again when a link names it again after another', async () => {
      const page = await openWithRead(`/legion?project=${PLATFORM}`);
      toggle(page, PLATFORM).click();
      harness.detectChanges();
      expect(stub().wideFrames).toEqual([]);
      await harness.navigateByUrl('/legion', LegionPageComponent);
      harness.detectChanges();
      expect(stub().wideFrames).toEqual([]);
      await harness.navigateByUrl(`/legion?project=${PLATFORM}`, LegionPageComponent);
      harness.detectChanges();
      expect(stub().wideFrames).toEqual([PLATFORM]);
    });
  });

  it('stops the page’s read and every list read when the page goes', async () => {
    const page = await openWithRead();
    toggle(page, PLATFORM).click();
    harness.detectChanges();
    const legion = harness.routeDebugElement!.injector.get(LegionService);
    legion.refresh();
    expect(pageCalls()[1].answer.observed).toBe(true);
    expect(listCalls()[0].answer.observed).toBe(true);
    harness.fixture.destroy();
    expect(pageCalls()[1].answer.observed).toBe(false);
    expect(listCalls()[0].answer.observed).toBe(false);
  });
});
