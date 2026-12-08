import {
  IN_GRID_NO_CELL,
  OWN_AUTOMATION,
  PLATFORM_JOB,
  PROJECT,
  VIEWED_AUTOMATION,
  composer,
  expect,
  fixtureState,
  focusedCell,
  grid,
  gridViolations,
  legendButton,
  legendCard,
  legion,
  open,
  resetFixture,
  settingsButton,
  settle,
  starterPrompts,
  test,
  waitForCentre,
} from './harness';

/**
 * The legion on a desktop with a mouse and a keyboard (1440x900): one tab
 * stop with arrow keys and Enter, the legend and the dot cards with Escape,
 * where a click lands, the header's Settings with the typed text, what the
 * screen does when the read fails or the switch is off, and reduced motion
 * (§ Click, keyboard, touch; § An empty legion, a failed read, an old
 * server; § The switch; § Motion; § The header and the input).
 */

/** The `data-cell`s of the frame row that holds `cell`, in DOM order. */
async function rowCells(page: import('@playwright/test').Page, cell: string): Promise<string[]> {
  return page
    .locator('app-legion .frame-row[role="row"]', {has: page.locator(`[data-cell="${cell}"]`)})
    .locator('[data-cell]')
    .evaluateAll((els) => els.map((el) => el.getAttribute('data-cell') ?? ''));
}

test.describe('keyboard', () => {
  test('the legion is one tab stop; arrows move, Enter opens a job in its panel', async ({page}) => {
    await open(page);
    await waitForCentre(page, 'legion');

    const cells = grid(page).locator('[data-cell]');
    expect(await cells.count()).toBeGreaterThan(1);
    await expect(grid(page).locator('[data-cell][tabindex="0"]')).toHaveCount(1);

    // In from the legend button, out with the next Tab: one stop.
    await legendButton(page).focus();
    await page.keyboard.press('Tab');
    const first = await focusedCell(page);
    expect(first, 'Tab from the legend lands in the grid').not.toBeNull();
    expect(first, 'Tab from the legend lands on a cell').not.toBe(IN_GRID_NO_CELL);
    await expect(grid(page).locator(`[data-cell="${first}"]`)).toHaveAttribute('tabindex', '0');
    await page.keyboard.press('Tab');
    // null only when the focus left the grid (IN_GRID_NO_CELL would be a
    // second stop inside it).
    expect(await focusedCell(page), 'a second Tab leaves the grid').toBeNull();
    await page.keyboard.press('Shift+Tab');
    expect(await focusedCell(page), 'Shift+Tab comes back to the same cell').toBe(first);

    // Right: the next cell of the frame. Down: the next frame.
    const firstRow = await rowCells(page, first!);
    await page.keyboard.press('ArrowRight');
    expect(await focusedCell(page)).toBe(firstRow[1]);
    await page.keyboard.press('ArrowDown');
    const below = await focusedCell(page);
    expect(below).not.toBeNull();
    expect(firstRow).not.toContain(below);
    // Still one tab stop, now on the cell the arrows reached.
    await expect(grid(page).locator('[data-cell][tabindex="0"]')).toHaveCount(1);
    await expect(grid(page).locator(`[data-cell="${below}"]`)).toHaveAttribute('tabindex', '0');

    // Walk to Platform's job "Upgrade the ingress chart" with the arrows.
    const target = `u:job:${PLATFORM_JOB}`;
    for (let i = 0; i < 40 && (await focusedCell(page)) !== target; i += 1) {
      const row = await rowCells(page, (await focusedCell(page))!);
      await page.keyboard.press(row.includes(target) ? 'ArrowRight' : 'ArrowDown');
    }
    expect(await focusedCell(page)).toBe(target);

    await page.keyboard.press('Enter');
    await expect(page).toHaveURL(new RegExp(`/jobs\\?.*job=${PLATFORM_JOB}`));
    await expect(page.locator('app-job-detail-panel')).toContainText('Upgrade the ingress chart');
  });

  test('the legend opens with the pointer and the keyboard and Escape closes it', async ({page}) => {
    await open(page);
    await waitForCentre(page, 'legion');
    await expect(legendCard(page)).toHaveCount(0);

    await legendButton(page).click();
    await expect(legendCard(page)).toBeVisible();
    await expect(legendButton(page)).toHaveAttribute('aria-expanded', 'true');
    await page.keyboard.press('Escape');
    await expect(legendCard(page)).toHaveCount(0);
    await expect(legendButton(page)).toHaveAttribute('aria-expanded', 'false');

    await legendButton(page).focus();
    await page.keyboard.press('Enter');
    await expect(legendCard(page)).toBeVisible();
    await page.keyboard.press('Escape');
    await expect(legendCard(page)).toHaveCount(0);

    // A click elsewhere closes it too.
    await legendButton(page).click();
    await expect(legendCard(page)).toBeVisible();
    await page.locator('.empty-title').click();
    await expect(legendCard(page)).toHaveCount(0);
  });

  test('Escape closes a card opened by hover while the composer keeps the focus', async ({page}) => {
    await open(page);
    await waitForCentre(page, 'legion');
    await expect(composer(page)).toBeFocused();

    const dots = page.locator('app-legion .dot-link');
    await dots.nth(0).hover();
    await expect(page.locator('app-legion .card')).toHaveCount(1);
    await expect(page.locator('app-legion .card')).toBeVisible();
    await page.keyboard.press('Escape');
    await expect(page.locator('app-legion .card')).toHaveCount(0);
    await expect(composer(page)).toBeFocused();

    // The next hover shows a card again.
    await dots.nth(1).hover();
    await expect(page.locator('app-legion .card')).toBeVisible();
  });
});

test.describe('where a click lands', () => {
  test("a viewer's click on another member's automation opens it read-only, with no Save", async ({page}) => {
    await open(page);
    await waitForCentre(page, 'legion');
    await page.locator(`app-legion [data-cell="u:automation:${VIEWED_AUTOMATION}"]`).click();
    await expect(page).toHaveURL(new RegExp(`/automations\\?automation=${VIEWED_AUTOMATION}`));
    await expect(page.getByText(/You can view this automation, but only its owner/)).toBeVisible();
    await expect(page.locator('input[disabled]').first()).toBeVisible();
    await expect(page.getByRole('button', {name: 'Save changes'})).toHaveCount(0);

    // The control: the caller's own automation offers Save on the same page,
    // so the absence above is the read-only rule, not a missing button.
    await page.goto('/', {waitUntil: 'domcontentloaded'});
    await waitForCentre(page, 'legion');
    await page.locator(`app-legion [data-cell="u:automation:${OWN_AUTOMATION}"]`).click();
    await expect(page).toHaveURL(new RegExp(`/automations\\?automation=${OWN_AUTOMATION}`));
    await expect(page.getByRole('button', {name: 'Save changes'})).toBeVisible();
  });

  test('the full view keeps a valid grid with a frame list open', async ({page}) => {
    await open(page, {path: '/settings/legion'});
    await expect(grid(page)).toBeVisible();
    const platform = page.locator(`app-legion [data-frame="${PROJECT.platform}"]`);
    await platform.locator('.list-toggle').click();
    await expect(platform.locator('.frame-list .list-row').first()).toBeVisible();
    await expect(platform.locator('.list-toggle')).toHaveAttribute('aria-expanded', 'true');
    await settle(page);
    expect(await gridViolations(page)).toEqual([]);
    // The list is its own read: the frame at 200 dots.
    const reads = (await fixtureState(page)).legionReads;
    expect(reads).toContain(`dots=200&project=${PROJECT.platform}`);
  });
});

test.describe('the way in and the names', () => {
  test('Settings lists the legion under Overview for every user, and /legion still leads there', async ({page}) => {
    await open(page, {path: '/settings/general'});
    const entry = page.locator('a.rail-item', {hasText: /^\s*Legion\s*$/});
    await expect(entry).toBeVisible();
    await expect(page.locator('.rail-group').last()).toHaveText('Overview');
    await entry.click();
    await expect(page).toHaveURL(/\/settings\/legion$/);
    await expect(grid(page)).toBeVisible();
    // The settings rail stays, with the legion's entry marked.
    await expect(entry).toHaveClass(/active/);

    await page.goto(`/legion?project=${PROJECT.platform}`, {waitUntil: 'domcontentloaded'});
    await expect(page).toHaveURL(new RegExp(`/settings/legion\\?project=${PROJECT.platform}$`));
    const platform = page.locator(`app-legion [data-frame="${PROJECT.platform}"]`);
    await expect(platform.locator('.list-toggle')).toHaveAttribute('aria-expanded', 'true');
  });

  test("the user's own personal project reads Personal project; another user's keeps its name", async ({page}) => {
    await open(page);
    await waitForCentre(page, 'legion');
    const names = page.locator('app-legion .frame-name');
    await expect(names.filter({hasText: 'Personal project'})).toHaveCount(1);
    await expect(names.filter({hasText: "Ada's Project"})).toHaveCount(0);
    await expect(names.filter({hasText: "Bob's Project"})).toHaveCount(1);
  });
});

test.describe('the header and the input', () => {
  test('Settings is labelled; text typed on the landing survives Settings and Back', async ({page}) => {
    await open(page);
    await waitForCentre(page, 'legion');
    await expect(page.locator('button.ide-btn[data-testid="chat-header-settings"]')).toHaveText(/Settings/);
    // Label in name: the labelled button is named by its visible text; its
    // tooltip stays a title.
    await expect(settingsButton(page)).toHaveAccessibleName('Settings');
    await expect(settingsButton(page)).toHaveAttribute('title', 'Session settings');
    // A new chat has no status dot.
    await expect(page.locator('.chat-header .status-dot')).toHaveCount(0);

    const text = 'Draft for the legion lane';
    await composer(page).fill(text);
    await settingsButton(page).click();
    await expect(page).toHaveURL(/\/sessions\/new/);
    await page.goBack();
    await expect(page).toHaveURL(/\/$/);
    await expect(composer(page)).toHaveValue(text);
  });

  test('defaults that fail to load show the line with Retry above the input, beside the legion', async ({page}) => {
    await open(page, {scenario: {defaults: 'refuse'}});
    await waitForCentre(page, 'legion');
    const line = page.locator('[data-testid="chat-draft-defaults"]');
    await expect(line).toBeVisible();
    await expect(line).toContainText('Project access changed');
    await expect(page.locator('[data-testid="chat-draft-defaults-retry"]')).toBeVisible();
    await expect(page.locator('[data-testid="chat-send"]')).toBeDisabled();
  });
});

test.describe('the read and the switch', () => {
  for (const variant of ['failing', 'html'] as const) {
    test(`a ${variant === 'html' ? 'non-JSON' : 'failing'} read shows no legion and no error`, async ({page}) => {
      await open(page, {scenario: {legion: variant}});
      await waitForCentre(page, 'quiet');
      await page.waitForTimeout(500);
      await expect(legion(page)).toHaveCount(0);
      await expect(starterPrompts(page)).toHaveCount(0);
      // The middle is quiet: the mark and the title, nothing else.
      await expect(page.locator('.empty-title')).toHaveText('What shall we conquer today?');
      await expect(page.locator('.empty-inner > *:not(srw-vexillum):not(.empty-title)')).toHaveCount(0);
      await expect(page.locator('[role="alert"]')).toHaveCount(0);
    });
  }

  // An old server's 404 brings the starter prompts back: legion-layout.spec.ts,
  // at every size.

  test('the switch off on this device: the starter prompts and no read at all', async ({page}) => {
    await open(page, {mirror: 'false', scenario: {preferences: {legion_view: false}}});
    await waitForCentre(page, 'prompts');
    // Long enough for a read to have been sent if the landing were going to.
    await page.waitForTimeout(1500);
    expect((await fixtureState(page)).legionReads).toEqual([]);
    await expect(legion(page)).toHaveCount(0);
  });

  test('a first visit on this device reads the legion only after the account answered', async ({page}) => {
    await open(page);
    await waitForCentre(page, 'legion');
    const calls = (await fixtureState(page)).calls;
    const preferences = calls.indexOf('GET /api/settings/preferences');
    const read = calls.findIndex((c) => c.startsWith('GET /api/me/legion'));
    expect(preferences).toBeGreaterThanOrEqual(0);
    expect(read).toBeGreaterThan(preferences);
    expect((await fixtureState(page)).legionReads[0]).toBe('frames=9&dots=9');
  });
});

test.describe('motion', () => {
  /** Animations running on the legion's rings. */
  function ringAnimations(page: import('@playwright/test').Page): Promise<number> {
    return page.evaluate(
      () => document.getAnimations().filter((a) => (a.effect as KeyframeEffect | null)?.target?.closest?.('app-legion .ring')).length,
    );
  }

  test('the rings breathe on arrival', async ({page}) => {
    await open(page);
    await expect(grid(page)).toBeVisible();
    expect(await ringAnimations(page), 'no ring animates: the reduced-motion check below would prove nothing').toBeGreaterThan(0);
  });

  test('reduced motion: no ring animates', async ({page}) => {
    await page.emulateMedia({reducedMotion: 'reduce'});
    await open(page);
    await expect(grid(page)).toBeVisible();
    expect(await ringAnimations(page)).toBe(0);
    const names = await page
      .locator('app-legion .ring')
      .evaluateAll((rings) => rings.map((r) => getComputedStyle(r).animationName));
    expect(names.length).toBeGreaterThan(0);
    expect(new Set(names)).toEqual(new Set(['none']));
  });
});

test.describe('the fixture server', () => {
  test('an /api path it has no mock for is a 500 and is recorded', async ({page}) => {
    await resetFixture(page);
    const response = await page.request.get('/api/no-such-route');
    expect(response.status()).toBe(500);
    expect((await fixtureState(page)).unmatched).toEqual(['GET /api/no-such-route']);
    // Clear it, or this test's own guard would (rightly) fail it.
    await resetFixture(page);
  });
});
