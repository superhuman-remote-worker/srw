import {type Locator, type Page} from '@playwright/test';

import {box, expect, open, settingsButton, test} from './harness';

/**
 * A live session's header (§ The header and the input, WP5): the fixture's
 * "Plan the week" session, connected on the stateless lane, with the shared
 * browser on, so the chat page projects its browser and Canvas toggles into
 * the header beside Settings, ⋮ and Disconnect. Run at 1440 and 375, in
 * English and German (playwright.config.ts, the `live-*` projects).
 */
const LIVE = '/sessions/00000005-0000-4000-8000-000000000008';

const header = (page: Page): Locator => page.locator('.chat-header');
const headerRight = (page: Page): Locator => page.locator('.chat-header .header-right');
const moreActions = (page: Page): Locator => headerRight(page).locator('app-icon-button', {hasText: 'more_vert'});
const settingsPane = (page: Page): Locator => page.locator('app-settings-pane');
const chips = (page: Page): Locator => page.locator('.chat-header .header-left app-badge[role="button"]');

async function openLive(page: Page): Promise<{german: boolean; wide: boolean}> {
  await open(page, {path: LIVE});
  await expect(page.locator('.chat-header .status-dot.connected')).toBeVisible();
  // The projected toggles and the last of the history are in: the header has its full crowd.
  await expect(headerRight(page).locator('app-icon-button', {hasText: 'dashboard_customize'})).toBeVisible();
  await expect(page.getByText('Done: the second review is now Friday')).toBeVisible();
  const german = (await page.evaluate(() => navigator.language)).startsWith('de');
  return {german, wide: page.viewportSize()!.width >= 1280};
}

test('the header holds Settings beside the projected toggles, ⋮ and Disconnect without overflowing', async ({page}) => {
  const {german, wide} = await openLive(page);
  const at = `${page.viewportSize()!.width}px${german ? ' de' : ''}`;

  // Nothing overflows: the header itself, its action row, the page.
  const overflow = await header(page).evaluate((h) => h.scrollWidth - h.clientWidth);
  expect(overflow, `${at}: the header overflows`).toBeLessThanOrEqual(1);
  const width = page.viewportSize()!.width;
  for (const action of await headerRight(page).locator(':scope > *').all()) {
    const rect = await action.boundingBox();
    if (!rect) continue; // an empty projection slot
    expect(rect.x, `${at}: a header action starts off screen`).toBeGreaterThanOrEqual(0);
    expect(rect.x + rect.width, `${at}: a header action is cut at the right`).toBeLessThanOrEqual(width + 1);
  }
  const sideways = await page.evaluate(() => document.documentElement.scrollWidth - window.innerWidth);
  expect(sideways, `${at}: the page scrolls sideways`).toBeLessThanOrEqual(1);

  // One Settings button, after the projected toggles and before ⋮.
  await expect(settingsButton(page)).toHaveCount(1);
  const order = await headerRight(page).evaluate((row) => {
    const children = [...row.children];
    const settings = children.findIndex((c) => c.matches('[data-testid="chat-header-settings"]'));
    const canvas = children.findIndex((c) => c.textContent?.includes('dashboard_customize'));
    const more = children.findIndex((c) => c.textContent?.includes('more_vert'));
    return {settings, canvas, more};
  });
  expect(order.canvas, `${at}: Settings comes after the Canvas toggle`).toBeLessThan(order.settings);
  expect(order.settings, `${at}: Settings comes before ⋮`).toBeLessThan(order.more);

  const tooltip = german ? 'Sitzungseinstellungen' : 'Session settings';
  if (wide) {
    // Labelled, and named by its label (label in name); the tooltip is a title.
    const label = german ? 'Einstellungen' : 'Settings';
    const labelled = page.locator('button.ide-btn[data-testid="chat-header-settings"]');
    await expect(labelled).toBeVisible();
    await expect(labelled).toHaveAccessibleName(label);
    await expect(labelled).toHaveAttribute('title', tooltip);
  } else {
    // A phone folds it to its icon; the tooltip names it.
    const iconOnly = page.locator('app-icon-button[data-testid="chat-header-settings"]');
    await expect(iconOnly).toBeVisible();
    await expect(page.locator('button.ide-btn[data-testid="chat-header-settings"]')).toHaveCount(0);
    await expect(iconOnly.locator('button')).toHaveAccessibleName(tooltip);
  }
});

test('on a phone down to 320 px the sidebar toggle and the connection dot keep their room', async ({page}) => {
  test.skip(page.viewportSize()!.width > 768, 'phones only');
  // Measured 2026-12-08: with Settings in the row, a labelled Disconnect cut
  // the connection dot at 360 px and the sidebar toggle to 6 px at 320. A
  // folded header shows Disconnect as its icon alone, named by its label.
  for (const width of [375, 360, 320]) {
    await page.setViewportSize({width, height: 667});
    const {german} = await openLive(page);
    const at = `${width}px${german ? ' de' : ''}`;
    const left = await box(page.locator('.chat-header .header-left'));
    const toggle = await box(page.locator('.chat-header .sidebar-toggle'));
    expect(toggle.right, `${at}: the sidebar toggle is cut`).toBeLessThanOrEqual(left.right + 0.5);
    if (width >= 360) {
      const dot = await box(page.locator('.chat-header .status-dot'));
      expect(dot.right, `${at}: the connection dot is cut`).toBeLessThanOrEqual(left.right + 0.5);
    }
    const disconnect = page.locator('app-icon-button[data-testid="chat-header-disconnect"] button');
    await expect(disconnect).toHaveAccessibleName(german ? 'Trennen' : 'Disconnect');
  }
});

test('⋮ no longer holds Session settings; Settings and a chip open the pane', async ({page}) => {
  const {german, wide} = await openLive(page);
  const tooltip = german ? 'Sitzungseinstellungen' : 'Session settings';

  await moreActions(page).locator('button').click();
  // The open menu's panel (it moves to <body> while open).
  const items = page.locator('.app-menu__panel[data-open] app-menu-item');
  await expect(items.first()).toBeVisible();
  const texts = (await items.allInnerTexts()).map((t) => t.trim());
  expect(texts.some((t) => t.startsWith(german ? 'Sitzungs-ID' : 'Copy session ID'))).toBe(true);
  expect(texts).not.toContain(tooltip);
  await page.keyboard.press('Escape');
  await expect(items.first()).toBeHidden();

  // The Settings button opens the pane.
  await settingsButton(page).click();
  await expect(settingsPane(page)).toBeVisible();
  await expect(settingsPane(page).getByText(tooltip, {exact: true}).first()).toBeVisible();

  // Afresh, without the pane: a chip still opens it. Clicked where the
  // header shows the chips; on a 375 phone the title row gives all its room
  // to the actions (it keeps about 60 px, the toggle and the dot) and clips
  // the chips, so there the keyboard reaches one (Enter), as everywhere.
  await page.goto(LIVE, {waitUntil: 'domcontentloaded'});
  await expect(page.locator('.chat-header .status-dot.connected')).toBeVisible();
  await expect(settingsPane(page)).toHaveCount(0);
  await expect(chips(page)).toHaveCount(2);
  const chip = chips(page).first();
  if (wide) {
    await expect(chip).toBeVisible();
    await chip.click();
  } else {
    await chip.focus();
    await page.keyboard.press('Enter');
  }
  await expect(settingsPane(page)).toBeVisible();
  await expect(settingsPane(page).getByText(tooltip, {exact: true}).first()).toBeVisible();
});
