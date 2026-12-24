import {
  FIXTURE_FRAMES,
  KNOWN_OVERFLOW,
  PROJECT,
  assertLanding,
  assertLegendCorner,
  assertStarterPrompts,
  box,
  composer,
  expect,
  fixtureState,
  frameRows,
  gridViolations,
  legendButton,
  legendCard,
  legion,
  messages,
  open,
  settingsButton,
  settle,
  test,
  waitForCentre,
} from './harness';

/**
 * The New chat screen at every size the config declares (375x667 and 390x844
 * phones with touch, 1280x700, 1280x800, 1440x900, German at 375x667 and
 * 1280x700), with each variant of the read the landing must hold without
 * scrolling (§ Acceptance: "The landing never scrolls"): the committed read,
 * 1,000 queued, 12 projects, empty, the switch off and an old server's 404
 * (the starter prompts), and a refused create (the recovery card); plus the
 * header's Settings button in its two forms and the full view's width.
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
    // tune icon alone on a phone (§ The header and the input). The labelled
    // form is named by its label (label in name); the icon alone by the
    // tooltip.
    if (width >= 1280) {
      await expect(page.locator('button.ide-btn[data-testid="chat-header-settings"]')).toBeVisible();
      await expect(settingsButton(page)).toHaveText(/Settings|Einstellungen/);
      await expect(settingsButton(page)).toHaveAccessibleName(/^(Settings|Einstellungen)$/);
    } else if (width <= 390) {
      await expect(page.locator('app-icon-button[data-testid="chat-header-settings"]')).toBeVisible();
      await expect(page.locator('button.ide-btn[data-testid="chat-header-settings"]')).toHaveCount(0);
      await expect(settingsButton(page).locator('button')).toHaveAccessibleName(
        /^(Session settings|Sitzungseinstellungen)$/,
      );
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

  test('the switch off shows the starter prompts unclipped and reads nothing', async ({page}, info) => {
    await open(page, {scenario: {preferences: {legion_view: false}}});
    await waitForCentre(page, 'prompts');
    await assertStarterPrompts(page, 'switch off', info.project.name);
    expect((await fixtureState(page)).legionReads).toEqual([]);
  });

  test("an old server's 404 shows the starter prompts, and they fit", async ({page}, info) => {
    await open(page, {scenario: {legion: 'missing'}});
    await waitForCentre(page, 'prompts');
    await assertStarterPrompts(page, '404', info.project.name);
    // One read, answered 404; no retry against an old server.
    expect((await fixtureState(page)).legionReads).toEqual(['frames=9&dots=9']);
  });

  test('the line above the input names the last session’s project and the workspace, with room for the longest name', async ({page}) => {
    const {width} = page.viewportSize()!;
    const projectName = 'Research and Development Platform, Northern Region (2026/2027)';
    const threads = [{id: 't1', user_id: '55555555-5555-4555-8555-555555555555', project_id: PROJECT.platform, status: 'active', last_activity: '2026-12-02T10:00:00Z', metadata: {}}];
    await open(page, {scenario: {projectName, threads}});
    await waitForCentre(page, 'legion');
    const project = page.locator('[data-testid="draft-project"] select');
    await expect(project).toHaveValue(PROJECT.platform);
    await expect(page.getByTestId('draft-workspace')).toHaveText(/Container \((because|weil)/);
    await expect(page.getByTestId('draft-connect-cloud')).toHaveAttribute('href', '/datasources');
    const line = await box(page.getByTestId('draft-target'));
    const parts = await Promise.all(['draft-project', 'draft-workspace', 'draft-connect-cloud'].map((id) => box(page.getByTestId(id))));
    for (const part of parts) {
      expect(part.left).toBeGreaterThanOrEqual(line.left - 1);
      expect(part.right).toBeLessThanOrEqual(line.right + 1);
    }
    // A phone keeps all three on one row; the wider screens may take two.
    if (width <= 768) expect(line.height).toBeLessThanOrEqual(56);
    await assertLanding(page, 'the longest project name');
  });

  test('a refused create keeps Retry sending on screen', async ({page}, info) => {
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
    // Wholly visible: inside the viewport AND not clipped by `.messages`
    // (IntersectionObserver clips by every scrolling ancestor), and inside
    // the scroller's own box; and the screen does not scroll.
    await expect(retry).toBeInViewport({ratio: 1});
    const button = await box(retry);
    const field = await box(messages(page));
    expect(button.top, 'Retry sending above the scroller').toBeGreaterThanOrEqual(field.top);
    expect(button.bottom, 'Retry sending below the scroller').toBeLessThanOrEqual(field.bottom);
    expect(button.bottom, 'Retry sending below the fold').toBeLessThanOrEqual(viewport.height);
    await assertLanding(page, 'recovery', {maxVerticalScroll: KNOWN_OVERFLOW.recovery[info.project.name] ?? 0});
    expect((await fixtureState(page)).creates).toHaveLength(1);
  });
});

test.describe('the full view', () => {
  test('/settings/legion draws every frame under its totals, the legend over it, and never scrolls sideways', async ({page}) => {
    await open(page, {path: '/settings/legion'});
    const grid = page.locator('app-legion [role="grid"]');
    await expect(grid).toBeVisible();
    await settle(page);
    await expect(frameRows(page)).toHaveCount(FIXTURE_FRAMES);
    await expect(page.locator('.legion-totals')).toBeVisible();
    // The legend's "i" stands on the title's row and its card floats over the
    // legion: closed on arrival, and opening it moves nothing (owner,
    // 2026-12-08). The field starts right under the totals line.
    await expect(legendCard(page)).toHaveCount(0);
    const title = await box(page.locator('.page-title'));
    const button = await box(legendButton(page));
    expect(button.top < title.bottom && title.top < button.bottom, "the legend is not on the title's row").toBe(true);
    const totals = await box(page.locator('.legion-totals'));
    const before = await box(grid);
    expect(before.top - totals.bottom, 'the field does not start under the totals').toBeLessThanOrEqual(24);
    await legendButton(page).click();
    await expect(legendCard(page)).toBeVisible();
    expect((await box(grid)).top, 'opening the legend moved the field').toBe(before.top);
    await expect(page.locator('.list-toggle')).toHaveCount(FIXTURE_FRAMES);
    const overflow = await page.evaluate(() => document.documentElement.scrollWidth - window.innerWidth);
    expect(overflow, 'the full view scrolls sideways').toBeLessThanOrEqual(1);
    expect(await gridViolations(page)).toEqual([]);
  });
});
