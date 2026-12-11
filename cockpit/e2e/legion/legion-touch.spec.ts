import {PROJECT, composer, expect, fixtureState, frameRows, grid, open, settle, test, waitForCentre} from './harness';

/**
 * The legion on a phone with a touch screen (390x844): the frame is the
 * touch target, and a tap lands on the full view at that project with its
 * list open and in view (§ The phone; WP4's gate).
 */

test.describe('a phone', () => {
  test('a tapped frame opens the full view at that project with its list open and in view', async ({page}) => {
    await open(page);
    await waitForCentre(page, 'legion');
    // The frames are the touch targets; the composer does not take the focus.
    await expect(page.locator('app-legion .frame-target').first()).toBeAttached();
    await expect(composer(page)).not.toBeFocused();

    // Research stands low in the full view (frames sort by name), so the
    // page has to scroll to it.
    const research = page.locator(`app-legion [data-frame="${PROJECT.research}"]`);
    await expect(research).toBeVisible();
    await research.tap();

    await expect(page).toHaveURL(new RegExp(`/settings/legion\\?project=${PROJECT.research}$`));
    const frame = page.locator(`app-legion [data-frame="${PROJECT.research}"]`);
    const list = frame.locator('.frame-list');
    await expect(list.locator('.list-row').first()).toBeVisible();
    await expect(frame.locator('.list-toggle')).toHaveAttribute('aria-expanded', 'true');
    await settle(page);
    await expect(frame.locator('.frame-row[role="row"]')).toBeInViewport();
    await expect(list).toBeInViewport();
    // The full view drew every frame, and the list made its own read.
    await expect(frameRows(page)).toHaveCount(6);
    expect((await fixtureState(page)).legionReads).toContain(`dots=200&project=${PROJECT.research}`);
  });

  test('the "No project" frame opens the full view at project=none', async ({page}) => {
    await open(page);
    await waitForCentre(page, 'legion');
    await page.locator('app-legion [data-frame="none"]').tap();
    await expect(page).toHaveURL(/\/legion\?project=none$/);
    const list = page.locator('app-legion [data-frame="none"] .frame-list');
    await expect(list.locator('.list-row').first()).toBeVisible();
    await settle(page);
    await expect(list).toBeInViewport();
    await expect(grid(page)).toBeVisible();
  });
});
