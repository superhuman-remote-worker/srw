import {expect, test as base, type Locator, type Page} from '@playwright/test';

/**
 * Shared wiring for the legion browser gate: the fixture server's scenario
 * control, opening the New chat screen, waiting for it to settle, and the
 * layout invariants every size is held to.
 *
 * Nothing here can reach a real orchestrator: fixture-server.mjs is the only
 * backend.
 */

// Mirrors of fixture-server.mjs and the committed fixture
// (src/app/core/models/fixtures/legion.json). Duplicated rather than
// imported: Playwright loads specs as CJS and cannot require the ESM server.
export const PROJECT = {
  ada: '22222222-2222-4222-8222-000000000005',
  bob: '22222222-2222-4222-8222-000000000004',
  ops: '22222222-2222-4222-8222-000000000003',
  platform: '22222222-2222-4222-8222-000000000001',
  research: '22222222-2222-4222-8222-000000000002',
} as const;
/** Research's "Weekly arXiv digest": Bob's, in a project Ada only views. */
export const VIEWED_AUTOMATION = '00000004-0000-4000-8000-000000000002';
/** "Morning brief": Ada's own, in no project. */
export const OWN_AUTOMATION = '00000004-0000-4000-8000-000000000005';
/** Platform's "Upgrade the ingress chart", waiting for review. */
export const PLATFORM_JOB = '00000003-0000-4000-8000-000000000002';
/** Frames in the committed fixture. */
export const FIXTURE_FRAMES = 6;

export type LegionVariant = 'fixture' | 'empty' | 'queued1000' | 'projects12' | 'failing' | 'html' | 'missing';

export interface Scenario {
  legion?: LegionVariant;
  /** The body of GET /api/settings/preferences. */
  preferences?: Record<string, unknown>;
  /** POST /api/persistent/threads. */
  create?: 'ok' | 'refuse';
  /** POST /api/persistent/threads/preview (the draft's defaults). */
  defaults?: 'ok' | 'refuse';
  /** The rows of GET /api/persistent/threads: where the user last worked. */
  threads?: Record<string, unknown>[];
  /** The user's own cloud root; a new chat offers to connect `not_connected`. */
  cloud?: 'not_connected' | 'connected' | 'failed';
  /** A longer name for the project "Platform". */
  projectName?: string;
  /** ISO opening time of the live session's optional third turn. */
  turnStartedAt?: string;
  /** The live session's stored rows, instead of its two turns. */
  messages?: Record<string, unknown>[];
  /** How long the history read of the live session takes. */
  messagesDelayMs?: number;
  /** The history read of the live session is a 503. */
  messagesFail?: boolean;
  /** The live session is an officer's. */
  officer?: boolean;
  /** How long the read of the live session itself takes, and with it what kind of session it is. */
  threadDelayMs?: number;
  /** How long a file of the live session takes. */
  pictureDelayMs?: number;
}

/** One frame of a session's event journal. */
export interface Frame {
  method: string;
  params: Record<string, unknown>;
}

export interface FixtureState {
  /** Every /api call in the order it arrived: `METHOD /path`. */
  calls: string[];
  legionReads: string[];
  unmatched: string[];
  creates: Record<string, unknown>[];
}

export function fixtureState(page: Page): Promise<FixtureState> {
  return page.request.get('/__e2e/state').then((r) => r.json());
}

/** Send frames down the open event stream of the live session. */
export async function sendFrames(page: Page, frames: Frame[]): Promise<void> {
  await page.request.post('/__e2e/frames', {data: frames});
}

export async function resetFixture(page: Page, scenario: Scenario = {}): Promise<void> {
  await page.request.post('/__e2e/reset', {data: scenario});
}

/**
 * Every test fails if the page made an /api call the fixture server has no
 * mock for (the server answers it 500 and records it), so a missing mock can
 * never pass as a quiet degradation.
 */
export const test = base.extend<{allMocked: void}>({
  allMocked: [
    async ({page}, use) => {
      await use();
      const state = await fixtureState(page);
      expect(state.unmatched, 'API calls the fixture server has no mock for').toEqual([]);
    },
    {auto: true},
  ],
});
export {expect};

export interface OpenOptions {
  scenario?: Scenario;
  /** The device's legion mirror (`cockpit:legionView`); undefined leaves none. */
  mirror?: 'true' | 'false';
  theme?: 'travertine' | 'senate';
  path?: string;
}

/** Reset the fixture, prime the device's storage and open a page (the New chat screen by default). */
export async function open(page: Page, options: OpenOptions = {}): Promise<void> {
  await resetFixture(page, options.scenario ?? {});
  await page.addInitScript(
    ({mirror, theme}) => {
      try {
        localStorage.clear();
        sessionStorage.clear();
        localStorage.setItem('cockpit:theme', theme);
        if (mirror !== null) localStorage.setItem('cockpit:legionView', mirror);
      } catch {
        /* private mode */
      }
      // A "ResizeObserver loop" error means the landing's room measurement
      // and the legion's fold feed each other; count them for the gate.
      const w = window as unknown as {__resizeObserverLoops: number};
      w.__resizeObserverLoops = 0;
      window.addEventListener('error', (event) => {
        if (/ResizeObserver loop/.test(event.message)) w.__resizeObserverLoops += 1;
      });
    },
    {mirror: options.mirror ?? null, theme: options.theme ?? 'travertine'},
  );
  // domcontentloaded, not load: the shell holds event streams open.
  await page.goto(options.path ?? '/', {waitUntil: 'domcontentloaded'});
}

export const messages = (page: Page): Locator => page.locator('.messages');
export const composer = (page: Page): Locator => page.locator('[data-testid="chat-composer"]');
export const legion = (page: Page): Locator => page.locator('app-legion');
export const grid = (page: Page): Locator => page.locator('app-legion [role="grid"]');
export const frameRows = (page: Page): Locator => page.locator('app-legion .frame-row[role="row"]');
export const legendButton = (page: Page): Locator => page.locator('app-legion-legend .legend-button');
export const legendCard = (page: Page): Locator => page.locator('app-legion-legend .legend-card');
export const starterPrompts = (page: Page): Locator => page.locator('.suggestion-chip');
export const settingsButton = (page: Page): Locator => page.locator('[data-testid="chat-header-settings"]');

/** What the middle of the New chat screen should show once settled. */
export type Centre = 'legion' | 'empty' | 'prompts' | 'quiet';

/** Wait for the landing's middle, then for its layout to stop moving. */
export async function waitForCentre(page: Page, centre: Centre): Promise<void> {
  await expect(page.locator('.empty-title')).toBeVisible();
  switch (centre) {
    case 'legion':
      await expect(grid(page)).toBeVisible();
      break;
    case 'empty':
      await expect(page.locator('.legion-empty')).toBeVisible();
      break;
    case 'prompts':
      await expect(starterPrompts(page).first()).toBeVisible();
      break;
    case 'quiet':
      // The read has answered (a failure or not the read); give the page a
      // moment to draw anything it would draw.
      await expect.poll(async () => (await fixtureState(page)).legionReads.length).toBeGreaterThan(0);
      break;
  }
  await settle(page);
}

/**
 * Wait for fonts, then for every finite animation and transition that can
 * move the layout to finish, then two frames. The rings' two breaths (4 s)
 * change no box and are not waited for, nor is anything that never ends (a
 * spinner).
 */
export async function settle(page: Page): Promise<void> {
  await page.evaluate(async () => {
    await document.fonts.ready;
    const moving = document
      .getAnimations()
      .filter((a) => !(a instanceof CSSAnimation && a.animationName === 'legion-breathe'))
      .filter((a) => a.effect?.getComputedTiming().endTime !== Infinity);
    await Promise.all(moving.map((a) => a.finished.catch(() => undefined)));
    await new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)));
  });
}

interface Box {
  top: number;
  bottom: number;
  left: number;
  right: number;
  width: number;
  height: number;
}

export async function box(locator: Locator): Promise<Box> {
  const rect = await locator.boundingBox();
  expect(rect, 'element has no layout box').not.toBeNull();
  const {x, y, width, height} = rect!;
  return {top: y, bottom: y + height, left: x, right: x + width, width, height};
}

/** Distinct line tops of an element's text: 1 when it stands on one line. */
export function textLines(locator: Locator): Promise<number> {
  return locator.evaluate((el) => {
    const range = document.createRange();
    range.selectNodeContents(el);
    return new Set([...range.getClientRects()].map((r) => Math.round(r.top))).size;
  });
}

/**
 * The only places `.messages` is allowed to scroll, by state and project, in
 * px: what this lane measured when it was written (December 2026), as a
 * ceiling that keeps it from growing. Both overflows are older than this lane
 * and than the legion, on screens the legion leaves as they were; whether to
 * remove them is a product decision (the starter prompts' size and spacing,
 * the recovery card's place), not a fix this lane makes:
 *
 * - `starter`: today's starter prompts (the switch off, a 404) in German at
 *   375x667 leave 6 px of the scroller's bottom padding to scroll. It
 *   predates the legion, which made that landing shorter.
 * - `recovery`: a refused first send shows the queued message as a turn above
 *   the recovery card; on a 375x667 phone the chat scrolls by 79 px (101 px in
 *   German), with Retry sending in view. 48 px of it are the row above the
 *   input that keeps the project changeable, which can be what was refused.
 *
 * Every other state and size keeps a strictly zero scroll.
 */
export const KNOWN_OVERFLOW: Readonly<Record<'starter' | 'recovery', Readonly<Record<string, number>>>> = {
  starter: {'layout-phone-375-de': 6},
  recovery: {'layout-phone-375': 79, 'layout-phone-375-de': 101},
};

/**
 * The New chat screen's layout invariants (§ Acceptance: "The landing never
 * scrolls"), checked together so a failure names the state and the size.
 * `maxVerticalScroll` is 0 except for `KNOWN_OVERFLOW`.
 */
export async function assertLanding(
  page: Page,
  state: string,
  options: {maxVerticalScroll?: number} = {},
): Promise<void> {
  const viewport = page.viewportSize()!;
  const at = `${state} at ${viewport.width}x${viewport.height}`;

  const scroller = await messages(page).evaluate((m) => ({
    vertical: m.scrollHeight - m.clientHeight,
    horizontal: m.scrollWidth - m.clientWidth,
  }));
  expect(scroller.vertical, `${at}: .messages scrolls vertically`).toBeLessThanOrEqual(
    options.maxVerticalScroll ?? 0,
  );
  // `.messages` clips sideways (overflow-x: hidden), so content wider than
  // it would be cut silently rather than scroll.
  expect(scroller.horizontal, `${at}: content wider than .messages`).toBeLessThanOrEqual(0);
  const page_ = await page.evaluate(() => document.documentElement.scrollWidth - window.innerWidth);
  expect(page_, `${at}: the page scrolls sideways`).toBeLessThanOrEqual(1);

  const input = await box(composer(page));
  expect(input.top, `${at}: composer above the screen`).toBeGreaterThanOrEqual(0);
  expect(input.bottom, `${at}: composer below the fold`).toBeLessThanOrEqual(viewport.height + 1);

  const header = await page.locator('.chat-header').evaluate((h) => h.scrollWidth - h.clientWidth);
  expect(header, `${at}: the header overflows`).toBeLessThanOrEqual(1);

  // Every drawn frame stands inside the scroller's box, not cut by it.
  const field = await box(messages(page));
  for (const frame of await page.locator('app-legion [data-frame], app-legion .frame--all').all()) {
    const f = await box(frame);
    expect(f.bottom, `${at}: a frame is cut at the bottom`).toBeLessThanOrEqual(field.bottom + 1);
    expect(f.right, `${at}: a frame is cut at the side`).toBeLessThanOrEqual(field.right + 1);
    expect(f.left, `${at}: a frame is cut at the side`).toBeGreaterThanOrEqual(field.left - 1);
  }

  // Desktop: the title stands on one line in board J's geometry, which the
  // landing takes while the legion shows (§ The screen). The starter
  // prompts keep today's larger title, which may wrap.
  if (viewport.width >= 1280 && (await page.locator('.empty-inner--legion').count()) > 0) {
    expect(await textLines(page.locator('.empty-title')), `${at}: the title wraps`).toBe(1);
  }

  const loops = await page.evaluate(() => (window as unknown as {__resizeObserverLoops: number}).__resizeObserverLoops);
  expect(loops, `${at}: ResizeObserver loop errors`).toBe(0);
}

/**
 * The starter prompts in place of the legion (the switch off, an old
 * server's 404): four prompts, no legion, none cut sideways (`.messages`
 * clips silently, the check the retired e2e/empty-state lane made), the title
 * and every prompt inside the scroller, and the landing's invariants with
 * zero scroll but for `KNOWN_OVERFLOW.starter`.
 */
export async function assertStarterPrompts(page: Page, state: string, project: string): Promise<void> {
  const viewport = page.viewportSize()!;
  const at = `${state} at ${viewport.width}x${viewport.height}`;
  await expect(starterPrompts(page)).toHaveCount(4);
  await expect(legion(page)).toHaveCount(0);
  const clipped = await page
    .locator('.suggestion-text')
    .evaluateAll((spans) => spans.filter((s) => s.scrollWidth > s.clientWidth).map((s) => s.textContent?.trim()));
  expect(clipped, `${at}: starter prompts cut sideways`).toEqual([]);
  const field = await box(messages(page));
  for (const el of await page.locator('.empty-title, .suggestion-chip').all()) {
    const b = await box(el);
    expect(b.top, `${at}: the starter prompts start above the scroller`).toBeGreaterThanOrEqual(field.top - 1);
    expect(b.bottom, `${at}: a starter prompt is below the fold`).toBeLessThanOrEqual(field.bottom + 1);
  }
  await assertLanding(page, state, {maxVerticalScroll: KNOWN_OVERFLOW.starter[project] ?? 0});
}

/** The legend's "i" at the top right of the landing's scroller, clear of the mark and the title. */
export async function assertLegendCorner(page: Page, state: string): Promise<void> {
  const viewport = page.viewportSize()!;
  const at = `${state} at ${viewport.width}x${viewport.height}`;
  const button = await box(legendButton(page));
  const field = await box(messages(page));
  expect(field.right - button.right, `${at}: legend not at the right edge`).toBeLessThanOrEqual(32);
  expect(button.top - field.top, `${at}: legend not at the top`).toBeLessThanOrEqual(32);
  expect(button.top - field.top, `${at}: legend above the scroller`).toBeGreaterThanOrEqual(0);
  for (const selector of ['.empty-title', '.empty-mark']) {
    const other = await box(page.locator(selector));
    const overlaps =
      button.left < other.right && other.left < button.right && button.top < other.bottom && other.top < button.bottom;
    expect(overlaps, `${at}: the legend overlaps ${selector}`).toBe(false);
  }
}

/**
 * The legion's ARIA grid structure, as an owned-elements check would read
 * it: every child of `role=grid` is a row (or rowgroup), every child of a
 * row is a cell. Generic `div`/`span` and `role=none` are looked through,
 * `aria-hidden` subtrees are skipped, and text directly in a row counts as a
 * child that is no cell. Returns the violations.
 */
export function gridViolations(page: Page): Promise<string[]> {
  return page.evaluate(() => {
    const GENERIC = new Set(['DIV', 'SPAN']);
    const problems: string[] = [];
    const describe = (el: Element) =>
      `${el.tagName.toLowerCase()}${el.getAttribute('role') ? `[role=${el.getAttribute('role')}]` : ''}.${[
        ...el.classList,
      ].join('.')}`;
    // The children an accessibility tree would hand to `parent`.
    const owned = (parent: Element): (Element | string)[] => {
      const out: (Element | string)[] = [];
      for (const node of parent.childNodes) {
        if (node.nodeType === Node.TEXT_NODE) {
          if ((node.textContent ?? '').trim()) out.push((node.textContent ?? '').trim());
          continue;
        }
        if (!(node instanceof Element)) continue;
        if (node.getAttribute('aria-hidden') === 'true') continue;
        const style = getComputedStyle(node);
        if (style.display === 'none' || style.visibility === 'hidden') continue;
        const role = node.getAttribute('role');
        if (role === 'none' || role === 'presentation' || (!role && GENERIC.has(node.tagName))) {
          out.push(...owned(node));
        } else {
          out.push(node);
        }
      }
      return out;
    };
    const grids = document.querySelectorAll('[role="grid"]');
    if (grids.length === 0) problems.push('no role=grid on the page');
    for (const g of grids) {
      for (const child of owned(g)) {
        if (typeof child === 'string') {
          problems.push(`text "${child}" directly in the grid`);
          continue;
        }
        const role = child.getAttribute('role');
        if (role !== 'row' && role !== 'rowgroup') {
          problems.push(`grid child ${describe(child)} is not a row`);
          continue;
        }
        const rows = role === 'rowgroup' ? owned(child) : [child];
        for (const row of rows) {
          if (typeof row === 'string' || row.getAttribute('role') !== 'row') {
            problems.push(`rowgroup child ${typeof row === 'string' ? row : describe(row)} is not a row`);
            continue;
          }
          for (const cell of owned(row)) {
            const cellRole = typeof cell === 'string' ? null : cell.getAttribute('role');
            if (cellRole !== 'gridcell' && cellRole !== 'columnheader' && cellRole !== 'rowheader') {
              problems.push(`row child ${typeof cell === 'string' ? `text "${cell}"` : describe(cell)} is not a cell`);
            }
          }
        }
      }
    }
    return problems;
  });
}

/** What `focusedCell` returns for a focused element inside the grid that is no cell of it (a List toggle, a list link). */
export const IN_GRID_NO_CELL = '<in the grid, on no cell>';

/**
 * The cell that holds the focus (`data-cell`); `IN_GRID_NO_CELL` when the
 * focus is inside the legion's grid on an element that is no cell; null only
 * when the focus is outside the grid.
 */
export function focusedCell(page: Page): Promise<string | null> {
  return page.evaluate((noCell) => {
    const el = document.activeElement;
    if (!el || !el.closest('[role="grid"]')) return null;
    return el.getAttribute('data-cell') ?? noCell;
  }, IN_GRID_NO_CELL);
}
