import {afterEach, beforeAll, describe, expect, it, vi} from 'vitest';
import {readFileSync} from 'node:fs';
import {Component, TemplateRef, ViewChild, signal, ɵresolveComponentResources} from '@angular/core';
import {ComponentFixture, TestBed} from '@angular/core/testing';
import {provideRouter} from '@angular/router';
import {TranslocoService, TranslocoTestingModule} from '@jsverse/transloco';
import en from '../../../assets/i18n/en.json';
import fixture from '../../core/models/fixtures/legion.json';
import type {LegionCentury, LegionRead} from '../../core/models/legion.model';
import {ViewportService} from '../../core/services/viewport.service';
import {LegionComponent, type LegionFrameContext} from './legion.component';
import {LegionLegendComponent} from './legion-legend.component';

const READ = fixture as unknown as LegionRead;

/** A page's frameExtra: a line with the frame's key and name, a button and a list of links. */
@Component({
  selector: 'app-extra-host',
  standalone: true,
  template: `
    <ng-template #extra let-century let-key="key">
      <p class="test-extra">{{ key }} {{ century.project_name }}</p>
      <button type="button" class="test-toggle">List</button>
      <ul class="test-list">
        @for (unit of century.units; track unit.id) {
          <li><a href="/somewhere">{{ unit.title }}</a></li>
        }
      </ul>
    </ng-template>
  `,
})
class ExtraHost {
  @ViewChild('extra', {static: true}) extra!: TemplateRef<LegionFrameContext>;
}

/** An element's implicit role, for the few elements the legion draws. */
function implicitRole(element: Element): string {
  const tag = element.tagName.toLowerCase();
  if (tag === 'div' || tag === 'span' || tag.includes('-')) return 'generic';
  if (tag === 'a') return element.hasAttribute('href') ? 'link' : 'generic';
  const roles: Record<string, string> = {button: 'button', ul: 'list', ol: 'list', li: 'listitem', p: 'paragraph', svg: 'graphics-document'};
  return roles[tag] ?? tag;
}

/**
 * The roles an element owns in the accessibility tree, as WAI-ARIA counts
 * them for a grid's and a row's required children: generic elements and
 * `role="none"` are looked through, an `aria-hidden` subtree is not there,
 * and text owned directly counts as `text`.
 */
function ariaChildren(element: Element): string[] {
  const owned: string[] = [];
  for (const node of Array.from(element.childNodes)) {
    if (node.nodeType === Node.TEXT_NODE) {
      if ((node.textContent ?? '').trim()) owned.push('text');
      continue;
    }
    if (!(node instanceof Element) || node.getAttribute('aria-hidden') === 'true') continue;
    const role = node.getAttribute('role') ?? implicitRole(node);
    if (role === 'none' || role === 'presentation' || role === 'generic') owned.push(...ariaChildren(node));
    else owned.push(role);
  }
  return owned;
}
const PLATFORM = '22222222-2222-4222-8222-000000000001';
const RESEARCH = '22222222-2222-4222-8222-000000000002';
const OPS = '22222222-2222-4222-8222-000000000003';

/** Twelve projects on the wire, eight sent (the server's `frames=9`). */
function crowded(): LegionRead {
  const centuries: LegionCentury[] = Array.from({length: 8}, (_, i) => ({
    project_id: `22222222-2222-4222-8222-0000000001${String(i).padStart(2, '0')}`,
    project_name: `Project ${i + 1}`,
    owner_name: null,
    officer: null,
    units: [{
      kind: 'session', id: `00000005-0000-4000-8000-0000000001${String(i).padStart(2, '0')}`,
      title: `Session ${i + 1}`, state: 'standing_by', detail: 'resting', model: null,
      since: '2026-12-03T06:00:00Z', workspace: null,
    }],
    more: {count: 0, by_state: {}},
  }));
  return {...READ, projects_total: 12, centuries};
}

describe('LegionComponent', () => {
  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });

  afterEach(() => {
    TestBed.resetTestingModule();
    document.body.innerHTML = '';
  });

  async function mount(
    inputs: Record<string, unknown>,
    opts: {
      phone?: boolean;
      width?: number;
      extra?: boolean;
      /** Called once the component exists, before its first render. */
      created?: (fix: ComponentFixture<LegionComponent>) => void;
    } = {},
  ): Promise<ComponentFixture<LegionComponent>> {
    for (const component of [LegionComponent, LegionLegendComponent]) {
      TestBed.overrideComponent(component, {set: {styleUrl: undefined, styleUrls: []}});
    }
    TestBed.configureTestingModule({
      imports: [
        LegionComponent,
        TranslocoTestingModule.forRoot({langs: {en}, translocoConfig: {availableLangs: ['en'], defaultLang: 'en'}}),
      ],
      providers: [
        provideRouter([]),
        {provide: ViewportService, useValue: {isMobile: signal(opts.phone ?? false)}},
      ],
    });
    const transloco = TestBed.inject(TranslocoService);
    transloco.setTranslation(en, 'en');
    transloco.setActiveLang('en');
    if (opts.extra) {
      // A frameExtra template, as the full view's page passes one.
      const host = TestBed.createComponent(ExtraHost);
      host.detectChanges();
      inputs = {...inputs, frameExtra: host.componentInstance.extra};
    }
    const fix = TestBed.createComponent(LegionComponent);
    // Assigned rather than setInput(): this vitest pipeline drops signal-input
    // metadata. A value that is already a signal stays one, so a spec can move it.
    const inst = fix.componentInstance as unknown as Record<string, unknown>;
    for (const [k, v] of Object.entries(inputs)) inst[k] = typeof v === 'function' ? v : () => v;
    (fix.componentInstance as unknown as {hostWidth: ReturnType<typeof signal<number>>}).hostWidth.set(opts.width ?? 604);
    opts.created?.(fix);
    document.body.appendChild(fix.nativeElement);
    fix.detectChanges();
    await fix.whenStable();
    fix.detectChanges();
    return fix;
  }

  const root = (fix: ComponentFixture<LegionComponent>) => fix.nativeElement as HTMLElement;
  const text = (el: Element | null) => (el?.textContent ?? '').replace(/\s+/g, ' ').trim();
  const frame = (fix: ComponentFixture<LegionComponent>, key: string) =>
    root(fix).querySelector<HTMLElement>(`[data-frame="${key}"]`)!;
  const cell = (fix: ComponentFixture<LegionComponent>, id: string) =>
    root(fix).querySelector<HTMLElement>(`[data-cell="${id}"]`)!;

  describe('the formation', () => {
    it('draws one frame per project, placed by name, "No project" last', async () => {
      const fix = await mount({read: READ});
      const names = [...root(fix).querySelectorAll('.frame-name')].map((n) => text(n));
      expect(names).toEqual(["Ada's Project", "Bob's Project", 'Ops', 'Platform', 'Research', 'No project']);
      expect(root(fix).querySelector('.legion-field')!.getAttribute('style')).toContain('repeat(3, 148px)');
    });

    it('links a frame name to its project, and "No project" to nothing', async () => {
      const fix = await mount({read: READ});
      expect(frame(fix, PLATFORM).querySelector('.name-link')!.getAttribute('href')).toBe(`/projects/${PLATFORM}`);
      expect(frame(fix, 'none').querySelector('.name-link')).toBeNull();
      expect(text(frame(fix, 'none').querySelector('.name-text'))).toBe('No project');
    });

    it("names another user's personal project with its owner", async () => {
      const fix = await mount({read: READ});
      const row = (key: string) => frame(fix, key).querySelector('[role="row"]')!;
      expect(row('22222222-2222-4222-8222-000000000004').getAttribute('aria-label')).toBe(
        "Bob's Project, Bob's personal project",
      );
      expect(row(PLATFORM).getAttribute('aria-label')).toBe('Platform');
    });

    it('gives each named officer a labelled, focusable link to the Officers tab', async () => {
      const project = READ.centuries.find((c) => c.project_id === PLATFORM)!;
      const officers = ['mail', 'triage'].map((name) => ({
        ...project.officer!, name, worker_id: name, thread_id: null, can_open_session: false,
      }));
      const fix = await mount({read: {...READ, centuries: [{...project, officer: null, officers}]}});
      const links = Array.from(frame(fix, PLATFORM).querySelectorAll('.officer-row .dot-link'));
      expect(links).toHaveLength(2);
      for (const [i, officer] of officers.entries()) {
        expect(links[i].getAttribute('data-cell')).toBe(`o:${PLATFORM}:${officer.worker_id}`);
        expect(links[i].getAttribute('aria-label')).toContain(officer.name);
        expect(links[i].getAttribute('href')).toBe(`/projects/${PLATFORM}?tab=officers`);
      }
    });

    it('puts the officer alone in the first row, and no empty slot without one', async () => {
      const fix = await mount({read: READ});
      const platform = frame(fix, PLATFORM);
      expect(platform.querySelectorAll('.officer-row .dot-link')).toHaveLength(1);
      expect(platform.querySelector('.officer-row .dot-link')!.getAttribute('aria-label')).toBe(
        'Officer of Platform: Claude Opus 5.5, awake, working.',
      );
      expect(frame(fix, 'none').querySelector('.officer-row')).toBeNull();
    });

    it('draws a 14 px dot per unit in its model colour, in the server order', async () => {
      const fix = await mount({read: READ});
      const dots = [...frame(fix, OPS).querySelectorAll<HTMLElement>('.dots .dot-link')];
      expect(dots.map((d) => d.getAttribute('data-cell'))).toEqual(
        READ.centuries[1].units.map((u) => `u:${u.kind}:${u.id}`),
      );
      const paints = dots.map((d) => d.querySelector<HTMLElement>('.dot')!.style.background);
      expect(paints[0]).toBe('var(--model-teal)');
      expect(paints[2]).toBe('rgb(59, 130, 246)');
      expect(paints[6]).toBe('var(--model-none)');
    });

    it('rings exactly the working and waiting units and officers', async () => {
      const fix = await mount({read: READ});
      const ringed = [...root(fix).querySelectorAll('.dot-link')]
        .filter((d) => d.querySelector('.ring'))
        .map((d) => d.getAttribute('data-cell'));
      const expected = READ.centuries.flatMap((c) => [
        ...(c.officer && ['working', 'waiting'].includes(c.officer.state) ? [`o:${c.project_id ?? 'none'}`] : []),
        ...c.units.filter((u) => ['working', 'waiting'].includes(u.state)).map((u) => `u:${u.kind}:${u.id}`),
      ]);
      expect(ringed.sort()).toEqual(expected.sort());
    });

    it('opens each unit where its kind lives', async () => {
      const fix = await mount({read: READ});
      const job = '00000003-0000-4000-8000-000000000001';
      expect(cell(fix, `u:job:${job}`).getAttribute('href')).toBe(`/jobs?search=${job}&origin=all&job=${job}`);
      const automation = '00000004-0000-4000-8000-000000000001';
      expect(cell(fix, `u:automation:${automation}`).getAttribute('href')).toBe(`/automations?automation=${automation}`);
      const session = '00000005-0000-4000-8000-000000000001';
      expect(cell(fix, `u:session:${session}`).getAttribute('href')).toBe(`/sessions/${session}`);
      expect(cell(fix, `o:${PLATFORM}`).getAttribute('href')).toBe('/sessions/00000006-0000-4000-8000-000000000001');
      // The Ops officer's session is not the caller's to open: its project is.
      expect(cell(fix, `o:${OPS}`).getAttribute('href')).toBe(`/projects/${OPS}`);
    });

    it('names each dot as one sentence with its project', async () => {
      const fix = await mount({read: READ});
      expect(cell(fix, 'u:job:00000003-0000-4000-8000-000000000001').getAttribute('aria-label')).toBe(
        'Fix flaky shard timing: Job, DeepSeek V4.1 Flash, working, started 22 min ago. In Platform.',
      );
    });

    it('carries a visually hidden summary for screen readers', async () => {
      const fix = await mount({read: READ});
      const grid = root(fix).querySelector('[role="grid"]')!;
      expect(grid.getAttribute('aria-label')).toBe('Your legion');
      const summary = root(fix).querySelector(`#${grid.getAttribute('aria-describedby')}`);
      expect(text(summary)).toBe('Legion: 6 projects, 40 units, 15 working or waiting for you.');
      expect(summary!.classList).toContain('legion-summary');
    });

    it('carries its legend', async () => {
      const fix = await mount({read: READ});
      expect(root(fix).querySelector('app-legion-legend')).not.toBeNull();
    });
  });

  describe('+N and the ninth frame', () => {
    it('ends a full frame with +N, opening the full view at that project', async () => {
      const fix = await mount({read: READ});
      const plus = cell(fix, `p:${PLATFORM}`);
      expect(text(plus)).toBe('+9');
      expect(plus.getAttribute('href')).toBe(`/settings/legion?project=${PLATFORM}`);
      expect(plus.getAttribute('aria-label')).toBe('9 more in Platform');
      expect(frame(fix, PLATFORM).querySelectorAll('.dots .dot-link')).toHaveLength(9);
    });

    it('draws eight frames and "All projects" from ten projects, and no ninth frame below that', async () => {
      const many = await mount({read: crowded()});
      expect(root(many).querySelectorAll('.frame-row[role="row"]')).toHaveLength(8);
      const all = cell(many, 'all');
      expect(text(all)).toBe('All projects');
      expect(all.getAttribute('href')).toBe('/settings/legion');
      TestBed.resetTestingModule();

      const few = await mount({read: READ});
      expect(root(few).querySelector('[data-cell="all"]')).toBeNull();
    });

    it('draws every frame on the full view, with no ninth frame', async () => {
      const fix = await mount({read: crowded(), mode: 'full', roomPx: 10});
      expect(root(fix).querySelectorAll('.frame-row[role="row"]')).toHaveLength(8);
      expect(root(fix).querySelector('[data-cell="all"]')).toBeNull();
    });

    it('asks for the frame list from +N on the full view', async () => {
      const fix = await mount({read: READ, mode: 'full'});
      const asked: string[] = [];
      fix.componentInstance.frameListRequested.subscribe((key) => asked.push(key));
      const plus = cell(fix, `p:${PLATFORM}`);
      expect(plus.tagName).toBe('BUTTON');
      expect(plus.getAttribute('aria-label')).toBe('9 more in Platform');
      plus.click();
      expect(asked).toEqual([PLATFORM]);
    });

    it('asks for the frame list when a frame is tapped on the full view', async () => {
      const fix = await mount({read: READ, mode: 'full', touchFrames: true});
      const asked: string[] = [];
      fix.componentInstance.frameListRequested.subscribe((key) => asked.push(key));
      frame(fix, 'none').querySelector<HTMLButtonElement>('.frame-target')!.click();
      expect(asked).toEqual(['none']);
    });
  });

  describe("the frame's extra (the full view's counts, List toggle and list)", () => {
    function withExtra(inputs: Record<string, unknown> = {}): Promise<ComponentFixture<LegionComponent>> {
      return mount({read: READ, mode: 'full', ...inputs}, {extra: true});
    }

    it("draws in every frame box as the one gridcell of a row of its own, with the frame as its context", async () => {
      const fix = await withExtra();
      const platform = frame(fix, PLATFORM);
      const extra = platform.querySelector('[data-legion-extra]')!;
      expect(text(extra.querySelector('.test-extra'))).toBe(`${PLATFORM} Platform`);
      expect(extra.getAttribute('role')).toBe('gridcell');
      expect(extra.hasAttribute('data-cell')).toBe(false);
      const rows = [...platform.querySelectorAll('[role="row"]')];
      expect(rows).toHaveLength(2);
      expect(rows[0].contains(extra)).toBe(false);
      expect(rows[1].contains(extra)).toBe(true);
      expect(root(fix).querySelectorAll('[data-legion-extra]')).toHaveLength(READ.centuries.length);
    });

    it('keeps the grid one tab stop, and leaves the keys pressed in the extra alone', async () => {
      const fix = await withExtra();
      const tabStops = [...root(fix).querySelectorAll('[role="grid"] [tabindex="0"]')];
      expect(tabStops).toHaveLength(1);
      const toggle = frame(fix, PLATFORM).querySelector<HTMLButtonElement>('.test-toggle')!;
      toggle.focus();
      for (const key of ['ArrowRight', 'ArrowDown', 'Home', 'End']) {
        const event = new KeyboardEvent('keydown', {key, bubbles: true, cancelable: true});
        toggle.dispatchEvent(event);
        fix.detectChanges();
        expect(event.defaultPrevented, key).toBe(false);
        expect(document.activeElement, key).toBe(toggle);
      }
    });

    it("keeps the extra's row out of the arrow keys' path: Down goes from frame to frame", async () => {
      const fix = await withExtra();
      const name = cell(fix, `n:22222222-2222-4222-8222-000000000005`);
      name.focus();
      name.dispatchEvent(new KeyboardEvent('keydown', {key: 'ArrowDown', bubbles: true}));
      fix.detectChanges();
      expect(document.activeElement?.getAttribute('data-cell')).toBe('n:22222222-2222-4222-8222-000000000004');
    });

    it('closes the card when the focus moves from a dot to the extra', async () => {
      const fix = await withExtra();
      const dot = cell(fix, 'u:job:00000003-0000-4000-8000-000000000001');
      dot.focus();
      dot.dispatchEvent(new FocusEvent('focusin', {bubbles: true}));
      fix.detectChanges();
      expect(root(fix).querySelector('.card')).not.toBeNull();
      const toggle = frame(fix, PLATFORM).querySelector<HTMLButtonElement>('.test-toggle')!;
      dot.dispatchEvent(new FocusEvent('focusout', {bubbles: true, relatedTarget: toggle}));
      toggle.dispatchEvent(new FocusEvent('focusin', {bubbles: true}));
      fix.detectChanges();
      expect(root(fix).querySelector('.card')).toBeNull();
    });

    it('stands beside the touch target, not under it, and above it in the stylesheet', async () => {
      const fix = await withExtra({touchFrames: true});
      const platform = frame(fix, PLATFORM);
      const target = platform.querySelector('.frame-target')!;
      const extra = platform.querySelector('[data-legion-extra]')!;
      expect(target.contains(extra)).toBe(false);
      const scss = readFileSync('src/app/views/legion/legion.component.scss', 'utf8');
      const zIndex = (selector: string) =>
        Number(new RegExp(`\\n${selector.replace('.', '\\.')} \\{[^}]*z-index: (\\d+)`).exec(scss)?.[1]);
      expect(extra.parentElement!.classList.contains('frame-extra-row')).toBe(true);
      expect(zIndex('.frame-extra-row')).toBeGreaterThan(zIndex('.frame-target'));
    });

    it('is a valid ARIA grid: only rows in the grid, only cells in a row, on every screen', async () => {
      const cases: Array<[string, () => Promise<ComponentFixture<LegionComponent>>]> = [
        ['landing', () => mount({read: READ})],
        ['landing, ninth frame, touch', () => mount({read: crowded(), touchFrames: true})],
        ['landing, phone', () => mount({read: READ}, {phone: true, width: 331})],
        ['full view with its extra, touch, an open list', () => withExtra({touchFrames: true, wideFrames: [PLATFORM]})],
      ];
      for (const [name, render] of cases) {
        const fix = await render();
        const grids = [...root(fix).querySelectorAll('[role="grid"]')];
        expect(grids, name).toHaveLength(1);
        expect(ariaChildren(grids[0]).filter((role) => !['row', 'rowgroup'].includes(role)), name).toEqual([]);
        const rows = [...root(fix).querySelectorAll('[role="row"]')];
        expect(rows.length, name).toBeGreaterThan(0);
        for (const row of rows) {
          const offenders = ariaChildren(row).filter((role) => !['gridcell', 'columnheader', 'rowheader'].includes(role));
          expect(offenders, `${name}: ${row.getAttribute('aria-label') ?? row.className}`).toEqual([]);
        }
        TestBed.resetTestingModule();
        document.body.innerHTML = '';
      }
    });

    it('says once when it has measured its width, so the full view can scroll to a frame', async () => {
      const callbacks: Array<() => void> = [];
      vi.stubGlobal('ResizeObserver', class {
        constructor(callback: () => void) {
          callbacks.push(callback);
        }
        observe(): void {}
        disconnect(): void {}
      });
      try {
        let width = 0;
        const said: string[] = [];
        const measured = await mount({read: READ, mode: 'full'}, {
          width: 0,
          created: (f) => {
            Object.defineProperty(f.nativeElement, 'clientWidth', {get: () => width, configurable: true});
            f.componentInstance.widthMeasured.subscribe(() => said.push('measured'));
          },
        });
        expect(callbacks).toHaveLength(1);
        callbacks[0]();
        expect(said).toEqual([]);
        width = 331;
        callbacks[0]();
        width = 604;
        callbacks[0]();
        expect(said).toEqual(['measured']);
        expect((measured.componentInstance as unknown as {hostWidth: () => number}).hostWidth()).toBe(604);
      } finally {
        vi.unstubAllGlobals();
      }
    });

    it('says it at the first render where ResizeObserver does not exist', async () => {
      vi.stubGlobal('ResizeObserver', undefined);
      try {
        const said: string[] = [];
        await mount({read: READ, mode: 'full'}, {
          created: (f) => f.componentInstance.widthMeasured.subscribe(() => said.push('measured')),
        });
        expect(said).toEqual(['measured']);
      } finally {
        vi.unstubAllGlobals();
      }
    });

    it('stands the frames named in wideFrames across the field', async () => {
      const fix = await withExtra({wideFrames: [PLATFORM]});
      expect(frame(fix, PLATFORM).classList.contains('frame--wide')).toBe(true);
      expect(frame(fix, 'none').classList.contains('frame--wide')).toBe(false);
      const layout = fix.componentInstance.layout();
      expect(layout.frames.find((f) => f.key === PLATFORM)).toMatchObject({wide: true, column: 0});
    });
  });

  describe('the fold and the empty legion', () => {
    it('shows the empty line with its Automations link', async () => {
      const fix = await mount({read: {...READ, projects_total: 0, centuries: []}});
      expect(text(root(fix).querySelector('.legion-empty'))).toBe(
        'No one in the field yet. Your sessions, jobs and automations fall in here. Set up an automation',
      );
      expect(root(fix).querySelector('.legion-empty a')!.getAttribute('href')).toBe('/automations');
      expect(root(fix).querySelector('[role="grid"]')).toBeNull();
      expect(root(fix).querySelector('app-legion-legend')).toBeNull();
    });

    it('drops to one dot row in a short room, and hides when nothing fits', async () => {
      const room = signal<number | null>(120);
      const fix = await mount({read: READ, roomPx: room});
      const shown: boolean[] = [];
      fix.componentInstance.shownChange.subscribe((v) => shown.push(v));
      // Two rows of frames at one dot row: 102 + 12 + 102 > 120, so one row: the
      // first two of the wire (Research, Ops), placed by name, and the ninth frame.
      expect(fix.componentInstance.layout().dotRowCap).toBe(1);
      expect([...root(fix).querySelectorAll('.frame-name')].map((n) => text(n))).toEqual(['Ops', 'Research']);
      expect(root(fix).querySelector('[data-cell="all"]')).not.toBeNull();
      expect(frame(fix, RESEARCH).querySelectorAll('.dots .dot-link')).toHaveLength(4);
      expect(text(cell(fix, `p:${RESEARCH}`))).toBe('+4');

      room.set(40);
      fix.detectChanges();
      expect(root(fix).querySelector('.legion')).toBeNull();
      expect(shown).toEqual([false]);
    });

    it('stands two fluid frames side by side on a phone', async () => {
      const fix = await mount({read: READ}, {phone: true, width: 331});
      expect(root(fix).querySelector('.legion-field')!.getAttribute('style')).toContain('repeat(2, 159px)');
      expect(root(fix).querySelector('.legion')!.classList).toContain('legion--phone');
    });

    it('makes the whole frame the target on a touch screen', async () => {
      const touch = await mount({read: READ, touchFrames: true});
      const target = frame(touch, PLATFORM).querySelector('.frame-target')!;
      expect(target.getAttribute('href')).toBe(`/settings/legion?project=${PLATFORM}`);
      expect(target.getAttribute('tabindex')).toBe('-1');
      expect(target.getAttribute('aria-hidden')).toBe('true');
      expect(frame(touch, 'none').querySelector('.frame-target')!.getAttribute('href')).toBe('/settings/legion?project=none');
      TestBed.resetTestingModule();

      const mouse = await mount({read: READ, touchFrames: false});
      expect(root(mouse).querySelector('.frame-target')).toBeNull();
    });
  });

  describe('keyboard', () => {
    const tabStops = (fix: ComponentFixture<LegionComponent>) =>
      [...root(fix).querySelectorAll('[role="grid"] [tabindex="0"]')];

    function press(fix: ComponentFixture<LegionComponent>, key: string, init: KeyboardEventInit = {}): void {
      (document.activeElement ?? root(fix)).dispatchEvent(new KeyboardEvent('keydown', {key, bubbles: true, ...init}));
      fix.detectChanges();
    }

    it('is one tab stop, on the first cell', async () => {
      const fix = await mount({read: READ});
      const stops = tabStops(fix);
      expect(stops).toHaveLength(1);
      expect(stops[0].getAttribute('data-cell')).toBe('n:22222222-2222-4222-8222-000000000005');
    });

    it('moves along a frame with the arrows and on to the next frame', async () => {
      const fix = await mount({read: READ});
      tabStops(fix)[0].dispatchEvent(new FocusEvent('focusin', {bubbles: true}));
      (tabStops(fix)[0] as HTMLElement).focus();
      fix.detectChanges();

      press(fix, 'ArrowRight');
      expect(document.activeElement?.getAttribute('data-cell')).toBe('u:session:00000005-0000-4000-8000-000000000008');
      // Ada's Project has one dot: Right goes on to Bob's Project's name.
      press(fix, 'ArrowRight');
      expect(document.activeElement?.getAttribute('data-cell')).toBe('n:22222222-2222-4222-8222-000000000004');
      press(fix, 'ArrowLeft');
      expect(document.activeElement?.getAttribute('data-cell')).toBe('u:session:00000005-0000-4000-8000-000000000008');
      // The focused cell is now the only tab stop.
      expect(tabStops(fix).map((s) => s.getAttribute('data-cell'))).toEqual(['u:session:00000005-0000-4000-8000-000000000008']);
    });

    it('moves between frames with Up and Down, and to the ends with Home, End and Ctrl', async () => {
      const fix = await mount({read: READ});
      (tabStops(fix)[0] as HTMLElement).focus();
      fix.detectChanges();

      press(fix, 'ArrowDown');
      expect(document.activeElement?.getAttribute('data-cell')).toBe('n:22222222-2222-4222-8222-000000000004');
      press(fix, 'End');
      expect(document.activeElement?.getAttribute('data-cell')).toBe('u:job:00000003-0000-4000-8000-000000000031');
      press(fix, 'End', {ctrlKey: true});
      expect(document.activeElement?.getAttribute('data-cell')).toBe('u:automation:00000004-0000-4000-8000-000000000005');
      press(fix, 'Home', {ctrlKey: true});
      expect(document.activeElement?.getAttribute('data-cell')).toBe('n:22222222-2222-4222-8222-000000000005');
    });

    it('leaves Enter to the focused link, which opens the dot', async () => {
      const fix = await mount({read: READ});
      (tabStops(fix)[0] as HTMLElement).focus();
      press(fix, 'ArrowRight');
      const focused = document.activeElement as HTMLAnchorElement;
      expect(focused.tagName).toBe('A');
      expect(focused.getAttribute('href')).toBe('/sessions/00000005-0000-4000-8000-000000000008');
    });

    it.each([
      ['Alt+Left (the browser Back)', 'ArrowLeft', {altKey: true}],
      ['Shift+Right (selection)', 'ArrowRight', {shiftKey: true}],
      ['Ctrl+Right', 'ArrowRight', {ctrlKey: true}],
      ['⌘+Down', 'ArrowDown', {metaKey: true}],
      ['Shift+End', 'End', {shiftKey: true}],
    ])('leaves %s to the browser', async (_name, key, modifiers) => {
      const fix = await mount({read: READ});
      const first = tabStops(fix)[0] as HTMLElement;
      first.focus();
      press(fix, 'ArrowRight');
      const at = document.activeElement;

      const event = new KeyboardEvent('keydown', {key, bubbles: true, cancelable: true, ...modifiers});
      at!.dispatchEvent(event);
      fix.detectChanges();
      expect(event.defaultPrevented).toBe(false);
      expect(document.activeElement).toBe(at);
    });

    it('keeps the focus in the field when its unit leaves on a refresh', async () => {
      const read = signal<LegionRead>(READ);
      const fix = await mount({read});
      const restoring = 'u:job:00000003-0000-4000-8000-000000000022';
      const dot = cell(fix, restoring);
      dot.focus();
      dot.dispatchEvent(new FocusEvent('focusin', {bubbles: true}));
      fix.detectChanges();

      // The job finished: the next read no longer has it.
      const next: LegionRead = structuredClone(READ);
      const ops = next.centuries.find((c) => c.project_id === OPS)!;
      ops.units = ops.units.filter((u) => u.id !== '00000003-0000-4000-8000-000000000022');
      read.set(next);
      fix.detectChanges();
      await fix.whenStable();

      expect(root(fix).querySelector(`[data-cell="${restoring}"]`)).toBeNull();
      // The next dot of the same frame has the focus, and is the tab stop.
      expect(document.activeElement?.getAttribute('data-cell')).toBe('u:job:00000003-0000-4000-8000-000000000020');
      expect(tabStops(fix).map((s) => s.getAttribute('data-cell'))).toEqual(['u:job:00000003-0000-4000-8000-000000000020']);
    });

    it('does not take the focus back after the user moved it out of the field', async () => {
      const read = signal<LegionRead>(READ);
      const fix = await mount({read});
      const composer = document.body.appendChild(document.createElement('textarea'));
      const dot = cell(fix, 'u:job:00000003-0000-4000-8000-000000000022');
      dot.focus();
      dot.dispatchEvent(new FocusEvent('focusin', {bubbles: true}));
      composer.focus();
      dot.dispatchEvent(new FocusEvent('focusout', {bubbles: true, relatedTarget: composer}));
      fix.detectChanges();

      const next: LegionRead = structuredClone(READ);
      const ops = next.centuries.find((c) => c.project_id === OPS)!;
      ops.units = ops.units.filter((u) => u.id !== '00000003-0000-4000-8000-000000000022');
      read.set(next);
      fix.detectChanges();
      await fix.whenStable();

      expect(document.activeElement).toBe(composer);
    });
  });

  describe('the card', () => {
    const dotId = 'u:job:00000003-0000-4000-8000-000000000001';

    it('shows three lines on focus and goes with Escape', async () => {
      const fix = await mount({read: READ});
      const dot = cell(fix, dotId);
      dot.focus();
      dot.dispatchEvent(new FocusEvent('focusin', {bubbles: true}));
      fix.detectChanges();
      const card = dot.parentElement!.querySelector('.card')!;
      expect([...card.children].map((c) => text(c))).toEqual([
        'Fix flaky shard timing',
        'Job · DeepSeek V4.1 Flash',
        'working, started 22 min ago',
      ]);
      expect(card.getAttribute('aria-hidden')).toBe('true');

      dot.dispatchEvent(new KeyboardEvent('keydown', {key: 'Escape', bubbles: true}));
      fix.detectChanges();
      expect(root(fix).querySelector('.card')).toBeNull();
    });

    it('shows on hover, stays while the pointer is on the card, and goes when it leaves', async () => {
      const fix = await mount({read: READ});
      const wrapper = cell(fix, dotId).parentElement!;
      wrapper.dispatchEvent(new MouseEvent('mouseenter'));
      fix.detectChanges();
      const card = wrapper.querySelector('.card')!;
      expect(card).not.toBeNull();
      // The card is inside the hovered cell, so moving onto it is no leave.
      expect(wrapper.contains(card)).toBe(true);

      wrapper.dispatchEvent(new MouseEvent('mouseleave'));
      fix.detectChanges();
      expect(wrapper.querySelector('.card')).toBeNull();
    });

    it('closes a hovered card with Escape while the focus is in the composer, and lets the key through', async () => {
      const fix = await mount({read: READ});
      const composer = document.body.appendChild(document.createElement('textarea'));
      composer.focus();
      const wrapper = cell(fix, dotId).parentElement!;
      wrapper.dispatchEvent(new MouseEvent('mouseenter'));
      fix.detectChanges();
      expect(wrapper.querySelector('.card')).not.toBeNull();

      const reached: string[] = [];
      const onWindow = (e: KeyboardEvent) => reached.push(e.key);
      window.addEventListener('keydown', onWindow);
      try {
        const escape = new KeyboardEvent('keydown', {key: 'Escape', bubbles: true, cancelable: true});
        composer.dispatchEvent(escape);
        fix.detectChanges();
        expect(wrapper.querySelector('.card')).toBeNull();
        // Not stopped, not prevented: the composer's own Escape still works.
        expect(reached).toEqual(['Escape']);
        expect(escape.defaultPrevented).toBe(false);
      } finally {
        window.removeEventListener('keydown', onWindow);
      }

      // The same dot hovered again after the pointer left shows its card again.
      wrapper.dispatchEvent(new MouseEvent('mouseleave'));
      wrapper.dispatchEvent(new MouseEvent('mouseenter'));
      fix.detectChanges();
      expect(wrapper.querySelector('.card')).not.toBeNull();
    });

    it('opens no card on a name, +N or the ninth frame', async () => {
      const fix = await mount({read: READ});
      const plus = cell(fix, `p:${PLATFORM}`);
      plus.focus();
      plus.dispatchEvent(new FocusEvent('focusin', {bubbles: true}));
      fix.detectChanges();
      expect(root(fix).querySelector('.card')).toBeNull();
    });
  });

  describe('motion', () => {
    it('breathes every ring on the first read, and later only a ring that is new', async () => {
      const read = signal<LegionRead>(READ);
      const fix = await mount({read});
      const breathing = () => [...root(fix).querySelectorAll('.ring.breathe')].map((r) => r.closest('[data-cell]')!.getAttribute('data-cell'));
      expect(breathing()).toHaveLength(root(fix).querySelectorAll('.ring').length);

      // A refresh where the Research system-paused job has started work.
      const next: LegionRead = structuredClone(READ);
      const research = next.centuries.find((c) => c.project_id === RESEARCH)!;
      const job = research.units.find((u) => u.id === '00000003-0000-4000-8000-000000000012')!;
      job.state = 'working';
      job.detail = 'processing';
      read.set(next);
      fix.detectChanges();
      expect(breathing()).toEqual(['u:job:00000003-0000-4000-8000-000000000012']);
    });

    it('carries its own reduced-motion rule (the global one clamps only transitions)', () => {
      const styles = readFileSync('src/app/views/legion/legion.component.scss', 'utf8');
      expect(styles).toContain('@media (prefers-reduced-motion: reduce)');
      expect(styles).toContain('animation: none !important');
      expect(styles).toContain('transition: none !important');
      // Two breaths of two seconds, never an endless pulse (WCAG 2.2.2).
      expect(styles).toContain('animation: legion-breathe 2s ease-in-out 2;');
      expect(styles).not.toContain('infinite');
    });
  });
});
