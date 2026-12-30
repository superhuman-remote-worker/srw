import type {Page, Route} from '@playwright/test';
import {expect, open, settle, test} from './harness';

/**
 * The search dialog in a real browser: the focus, the keys, the layout with
 * the longest texts. The three answers it shows come from here, on top of the
 * fixture server. What it asks for and shows when is in
 * src/app/shell/search/search-results.spec.ts.
 */
const ME = '55555555-5555-4555-8555-555555555555';
const OTHER = '66666666-6666-4666-8666-666666666666';
const PROJECT = '22222222-2222-4222-8222-000000000001';
const SESSION = '00000005-0000-4000-8000-000000000008';
const LONG = 'Rechnungsexport '.repeat(14) + 'Donaudampfschifffahrtsgesellschaftskapitaensmuetzenverordnung'.repeat(3);

const hit = (id: string, title: string, passage: string | null, user: string | null = ME) => ({
  id, user_id: user, title, project_id: PROJECT, status: 'active', shown_at: '2025-11-03T09:00:00Z',
  match: passage === null ? null : {message_id: `m-${id}`, turn_number: 1, role: 'human', passage},
});

async function mockSearch(page: Page, {delay = 0} = {}): Promise<{query: string; scope: string; limit: number}[]> {
  const asked: {query: string; scope: string; limit: number}[] = [];
  await page.route('**/api/sessions/search', async (route: Route) => {
    const body = route.request().postDataJSON() as {query: string; scope: string; limit: number};
    asked.push(body);
    if (delay) await new Promise((done) => setTimeout(done, delay));
    if (body.query === 'broken' && body.scope === 'mine') return route.fulfill({status: 503, json: {detail: {code: 'session_search_too_slow'}}});
    const found = body.query.startsWith('export');
    const sessions = !found ? [] : body.scope === 'others'
      ? [hit('o1', 'Export of the invoices', '…can the export use another template…', OTHER)]
      : [
        hit(SESSION, 'Monthly run', '…the <b>export</b> fails when the customer has no address…'),
        hit('s2', LONG, `…${LONG} export ${LONG}`),
        ...Array.from({length: 8}, (_, i) => hit(`s${i + 3}`, `Session ${i + 3} about an export`, null)),
      ];
    await route.fulfill({json: {words: [body.query.toLowerCase()], sessions, has_more: found && body.scope === 'mine'}}).catch(() => undefined);
  });
  await page.route('**/api/jobs?*search=*', (route) => route.fulfill({json: {
    jobs: new URL(route.request().url()).searchParams.get('search')?.startsWith('export')
      ? [{id: 'j1', title: 'Build the tool', description: 'Write the export of all invoices', status: 'completed', user_id: ME, created_at: '2026-12-01T09:00:00Z'}]
      : [],
    total: null, total_is_capped: false, has_more: false, limit: 5, offset: 0,
  }}));
  return asked;
}

const dialog = (page: Page) => page.locator('app-search-dialog [role="dialog"]');
const field = (page: Page) => dialog(page).getByRole('combobox');
const options = (page: Page) => dialog(page).getByRole('option');
const selected = (page: Page) => dialog(page).locator('[role="option"][aria-selected="true"]');
const phone = (page: Page) => page.viewportSize()!.width < 768;

async function openSearch(page: Page): Promise<void> {
  if (!phone(page)) return page.keyboard.press('Control+k');
  await page.locator('app-sidebar-toggle button, .sidebar-toggle').first().tap();
  await page.locator('.rail-search').tap();
}

test('opens with the focus in the field, finds, and opens a session with the keyboard', async ({page}) => {
  test.skip(phone(page), 'the keyboard');
  await mockSearch(page);
  await open(page);
  const composer = page.getByTestId('chat-composer');
  await composer.click();
  await page.keyboard.press('Control+k');
  await expect(field(page)).toBeFocused();
  await expect(options(page).first()).toHaveAttribute('href', '/');

  await page.keyboard.type('export');
  await expect(dialog(page).locator('[data-group="own"] a')).toHaveCount(10);
  await expect(selected(page)).toHaveAttribute('href', `/sessions/${SESSION}?message=m-${SESSION}&turn=1`);
  await expect(dialog(page).locator('mark').first()).toHaveText('export');
  await expect(dialog(page).locator('.passage').first()).toContainText('<b>export</b>');

  // Every row can be reached and is brought into view, and the focus stays.
  const count = await options(page).count();
  for (let i = 1; i < count; i++) await page.keyboard.press('ArrowDown');
  await expect(selected(page)).toBeInViewport();
  await page.keyboard.press('ArrowDown');
  await expect(selected(page)).toHaveAttribute('href', new RegExp(SESSION));
  await expect(dialog(page).locator('.heading').first()).toBeInViewport();
  await expect(field(page)).toBeFocused();

  await page.keyboard.press('Enter');
  await expect(dialog(page)).toHaveCount(0);
  // Where it opens, and that the focus goes there: open-at-message.spec.ts.
  await expect(page).toHaveURL(new RegExp(`/sessions/${SESSION}`));
});

test('Esc gives the focus back, and Tab stays in the dialog', async ({page}) => {
  test.skip(phone(page), 'the keyboard');
  await mockSearch(page);
  await open(page);
  const composer = page.getByTestId('chat-composer');
  await composer.fill('a draft');
  await page.keyboard.press('Control+k');
  await expect(field(page)).toBeFocused();
  await page.keyboard.press('Tab');
  await expect(dialog(page).locator('.close')).toBeFocused();
  await page.keyboard.press('Tab');
  await expect(field(page)).toBeFocused();
  // A click between the rows takes no key away from the dialog.
  await dialog(page).locator('.hints').click();
  await page.keyboard.press('Escape');
  await expect(dialog(page)).toHaveCount(0);
  await expect(composer).toBeFocused();
  await expect(composer).toHaveValue('a draft');
});

test('opens in Settings too, where the rail has no Search row', async ({page}) => {
  test.skip(phone(page), 'the keyboard');
  await open(page, {path: '/settings/legion'});
  await expect(page.locator('.rail-back')).toBeVisible();
  await page.keyboard.press('Control+k');
  await expect(field(page)).toBeFocused();
});

test('the layout holds with the longest titles, in every state', async ({page}, info) => {
  await mockSearch(page);
  await open(page);
  await expect(page.getByTestId('chat-composer')).toBeVisible();
  await openSearch(page);
  await expect(field(page)).toBeFocused();
  const shot = async (state: string) => {
    await settle(page);
    const wide = await dialog(page).evaluate((el) => [el, ...el.querySelectorAll('.results, .field, .row')]
      .filter((part) => part.scrollWidth > part.clientWidth + 1).map((part) => part.className));
    expect(wide, `${state}: wider than the dialog`).toEqual([]);
    // A placeholder that is too long is cut without a sign.
    const cut = await field(page).evaluate((input: HTMLInputElement) => {
      const text = Object.assign(document.createElement('canvas').getContext('2d')!, {font: getComputedStyle(input).font});
      return text.measureText(input.placeholder).width - input.clientWidth;
    });
    expect(cut, `${state}: the placeholder is cut`).toBeLessThanOrEqual(0);
    const box = (await dialog(page).boundingBox())!;
    const size = page.viewportSize()!;
    expect(box.x, state).toBeGreaterThanOrEqual(0);
    expect(box.x + box.width, state).toBeLessThanOrEqual(size.width);
    expect(box.y + box.height, state).toBeLessThanOrEqual(size.height);
    if (phone(page)) expect([box.width, box.height], `${state}: full screen`).toEqual([size.width, size.height]);
    await info.attach(state, {body: await page.screenshot(), contentType: 'image/png'});
    if (process.env['SEARCH_SHOTS']) await page.screenshot({path: `${process.env['SEARCH_SHOTS']}/${info.project.name}-${state}.png`});
    return box;
  };
  const empty = await shot('1-start');
  await field(page).fill('export');
  await expect(dialog(page).locator('[data-group="jobs"] a')).toHaveCount(1);
  const found = await shot('2-found');
  expect(found.height, 'the dialog keeps its height').toBe(empty.height);
  await dialog(page).locator('.results').evaluate((el) => el.scrollTo(0, el.scrollHeight));
  await shot('3-end');
  await field(page).fill('xyz');
  await expect(dialog(page).locator('.empty')).toBeVisible();
  await shot('4-nothing');
  await field(page).fill('broken');
  await expect(dialog(page).locator('.failed')).toBeVisible();
  await shot('5-failed');
});

test('an admin on "All data" finds everyone else\'s sessions below their own, with their owner', async ({page}, info) => {
  const asked = await mockSearch(page);
  await page.route('**/api/auth/me', async (route) => {
    const answer = await route.fetch();
    const {user} = await answer.json() as {user: object};
    await route.fulfill({response: answer, json: {user: {...user, is_admin: true}}});
  });
  await open(page, {theme: 'senate'});
  await expect(page.getByTestId('chat-composer')).toBeVisible();
  await openSearch(page);
  await field(page).fill('export');
  const others = dialog(page).locator('[data-group="others"]');
  await expect(others.locator('a')).toHaveCount(1);
  await expect(others.locator('.person')).toHaveText(/\S/);
  await expect(dialog(page).locator('[data-group="own"] .person')).toHaveCount(0);
  expect(asked.map((body) => [body.scope, body.limit])).toEqual([['mine', 10], ['others', 5]]);
  await others.scrollIntoViewIfNeeded();
  await settle(page);
  if (process.env['SEARCH_SHOTS']) await page.screenshot({path: `${process.env['SEARCH_SHOTS']}/${info.project.name}-6-others.png`});
});

test('a tap opens the result, and the drawer is closed behind it', async ({page}) => {
  test.skip(!phone(page), 'touch');
  await mockSearch(page);
  await open(page);
  await expect(page.getByTestId('chat-composer')).toBeVisible();
  await openSearch(page);
  await expect(page.locator('app-sidebar')).toHaveClass(/collapsed/);
  await field(page).fill('export');
  const first = dialog(page).locator('[data-group="own"] a').first();
  expect((await first.boundingBox())!.height).toBeGreaterThanOrEqual(44);
  await first.tap();
  await expect(dialog(page)).toHaveCount(0);
  await expect(page).toHaveURL(new RegExp(`/sessions/${SESSION}`));
});

test('the /sessions page has a button for it', async ({page}) => {
  await open(page, {path: '/sessions'});
  await page.locator('.page-header app-button').click();
  await expect(field(page)).toBeFocused();
});
