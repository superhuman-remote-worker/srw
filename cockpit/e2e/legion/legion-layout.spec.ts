import {
  FIXTURE_FRAMES,
  PROJECT,
  assertLanding,
  assertLegendCorner,
  box,
  composer,
  expect,
  fixtureState,
  frameRows,
  gridViolations,
  legendCard,
  legion,
  open,
  settingsButton,
  settle,
  starterPrompts,
  test,
  waitForCentre,
} from './harness';

/**
 * The New chat screen at every size the config declares (375x667 and 390x844
 * phones with touch, 1280x700, 1280x800, 1440x900, German at 375x667 and
 * 1280x700), with each variant of the read the landing must hold without
 * scrolling (§ Acceptance: "The landing never scrolls"), plus the header's
 * Settings button in its two forms and the full view's width.
 */

function isPhone(width: number): boolean {
  return width <= 768;
}

test.describe('the New chat screen', () => {
  test('the committed read fits, with the legend in its corner and a valid grid', async ({page}) => {
    const {width} = page.viewportSize()!;
    await open(page);
    await waitForCentre(page, 'legion');
    await assertLanding(page, 'committed read');
    await assertLegendCorner(page, 'committed read');
    expect(await gridViolations(page)).toEqual([]);

    // Every frame drawn is one of the read's, and a phone too keeps a frame.
    const frames = await frameRows(page).count();
    expect(frames).toBeGreaterThan(0);
    expect(frames).toBeLessThanOrEqual(FIXTURE_FRAMES);
    // The legend is closed on arrival on the landing (open on the full view).
    await expect(legendCard(page)).toHaveCount(0);

    // The header's Settings button: labelled where the header has room, its
    // tune icon alone on a phone (§ The header and the input).
    if (width >= 1280) {
      await expect(page.locator('button.ide-btn[data-testid="chat-header-settings"]')).toBeVisible();
      await expect(settingsButton(page)).toHaveText(/Settings|Einstellungen/);
    } else if (width <= 390) {
      await expect(page.locator('app-icon-button[data-testid="chat-header-settings"]')).toBeVisible();
      await expect(page.locator('button.ide-btn[data-testid="chat-header-settings"]')).toHaveCount(0);
    }
    await expect(settingsButton(page)).toHaveCount(1);

    // A desktop gives the composer the focus; a phone does not (no keyboard
    // springs up over the legion).
    if (isPhone(width)) await expect(composer(page)).not.toBeFocused();
    else await expect(composer(page)).toBeFocused();
  });

  test('1,000 queued jobs in one project draw the cap and one +N', async ({page}) => {
    await open(page, {scenario: {legion: 'queued1000'}});
    await waitForCentre(page, 'legion');
    await assertLanding(page, '1,000 queued');
    const frame = page.locator(`app-legion [data-frame="${PROJECT.platform}"]`);
    const drawn = await frame.locator('.dot-link').count();
    const plus = await frame.locator('.plus').innerText();
    expect(plus).toMatch(/^\+\d+$/);
    expect(drawn).toBeGreaterThan(0);
    expect(drawn + Number(plus.slice(1)), 'the drawn dots and +N count every queued job').toBe(1000);
    await expect(frame.locator('.plus')).toHaveCount(1);
  });

  test('twelve projects: at most eight frames and the place that opens the full view', async ({page}) => {
    await open(page, {scenario: {legion: 'projects12'}});
    await waitForCentre(page, 'legion');
    await assertLanding(page, '12 projects');
    const frames = await frameRows(page).count();
    expect(frames).toBeGreaterThan(0);
    expect(frames).toBeLessThanOrEqual(8);
    await expect(page.locator('app-legion a.frame--all')).toBeVisible();
    expect(await gridViolations(page)).toEqual([]);
  });

  test('an empty legion shows the one line', async ({page}) => {
    await open(page, {scenario: {legion: 'empty'}});
    await waitForCentre(page, 'empty');
    await assertLanding(page, 'empty legion');
    await expect(page.locator('.legion-empty a')).toHaveAttribute('href', '/automations');
  });

  test('the switch off shows the starter prompts unclipped and reads nothing', async ({page}) => {
    await open(page, {scenario: {preferences: {legion_view: false}}});
    await waitForCentre(page, 'prompts');
    await assertLanding(page, 'switch off', {today: true});
    await expect(starterPrompts(page)).toHaveCount(4);
    await expect(legion(page)).toHaveCount(0);
    // `.messages` clips sideways, so a chip whose text outgrows it would be
    // cut silently (the check the retired e2e/empty-state lane made).
    const clipped = await page.locator('.suggestion-text').evaluateAll((spans) =>
      spans.filter((s) => s.scrollWidth > s.clientWidth).map((s) => s.textContent?.trim()),
    );
    expect(clipped, 'starter prompts cut sideways').toEqual([]);
    expect((await fixtureState(page)).legionReads).toEqual([]);
  });

  test('a refused create keeps Retry sending on screen', async ({page}) => {
    const viewport = page.viewportSize()!;
    await open(page, {scenario: {create: 'refuse'}});
    await waitForCentre(page, 'legion');
    await composer(page).fill('Survey the reranker papers');
    const send = page.locator('[data-testid="chat-send"]');
    await expect(send).toBeEnabled();
    await send.click();
    const retry = page.getByRole('button', {name: /Retry sending|Erneut senden/});
    await expect(retry).toBeVisible();
    await settle(page);
    // The recovery state has no legion and makes no further read: its room
    // is the recovery card's (Task 8, Important 1).
    await expect(legion(page)).toHaveCount(0);
    const button = await box(retry);
    expect(button.top, 'Retry sending above the screen').toBeGreaterThanOrEqual(0);
    expect(button.bottom, 'Retry sending below the fold').toBeLessThanOrEqual(viewport.height);
    expect((await fixtureState(page)).creates).toHaveLength(1);
  });
});

test.describe('the full view', () => {
  test('/legion draws every frame with its legend open and never scrolls sideways', async ({page}) => {
    await open(page, {path: '/legion'});
    await expect(page.locator('app-legion [role="grid"]')).toBeVisible();
    await settle(page);
    await expect(frameRows(page)).toHaveCount(FIXTURE_FRAMES);
    await expect(legendCard(page)).toBeVisible();
    await expect(page.locator('.legion-totals')).toBeVisible();
    await expect(page.locator('.list-toggle')).toHaveCount(FIXTURE_FRAMES);
    const overflow = await page.evaluate(() => document.documentElement.scrollWidth - window.innerWidth);
    expect(overflow, 'the full view scrolls sideways').toBeLessThanOrEqual(1);
    expect(await gridViolations(page)).toEqual([]);
  });
});
