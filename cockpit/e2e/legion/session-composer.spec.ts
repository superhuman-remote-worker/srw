import {box, expect, open, test} from './harness';

test('a running session keeps one clock, Stop, Steer and Queue across reload', async ({page}) => {
  const phone = page.viewportSize()!.width < 768;
  if (phone) await page.setViewportSize({width: 320, height: 640});
  await page.emulateMedia({reducedMotion: 'no-preference'});
  await open(page, {
    path: '/sessions/00000005-0000-4000-8000-000000000008',
    scenario: {
      turnStartedAt: new Date(Date.now() - 70_000).toISOString(),
      preferences: {session_enter_action: 'steer'},
    },
  });
  const german = await page.evaluate(() => navigator.language.startsWith('de'));
  const clock = page.getByRole('timer');
  const stop = page.getByTestId('chat-stop');
  const steer = page.getByTestId('chat-steer');
  const queue = page.getByTestId('chat-send');
  const ring = () => stop.evaluate(el => getComputedStyle(el, '::after').animationName);
  const elapsed = german ? /^1 Min\. \d{2} Sek\.$/ : /^1m \d{2}s$/;
  await expect(clock).toHaveCount(1);
  await expect(clock).toHaveText(elapsed);
  await expect(clock).toHaveAttribute('aria-live', 'off');
  await expect(page.locator('[role="status"] [role="timer"]')).toHaveCount(0);
  const first = await clock.innerText();
  await expect(clock).not.toHaveText(first);
  await expect.poll(ring).toContain('spin');
  const toggle = page.locator('.turn-clock');
  await toggle.click();
  await expect(clock).toHaveCount(0);
  await expect.poll(ring).toBe('none');
  await expect(stop).toBeEnabled();
  await toggle.click();
  await expect(clock).toHaveText(elapsed);
  await page.emulateMedia({reducedMotion: 'reduce'});
  await expect.poll(ring).toBe('none');

  await page.reload({waitUntil: 'domcontentloaded'});
  await expect(clock).toHaveText(elapsed);
  await expect(stop).toHaveAccessibleName(german ? 'Stoppen' : 'Stop');
  await expect(steer).toHaveAccessibleName(german ? 'Nachsteuern' : 'Steer');
  await expect(queue).toHaveAccessibleName(german ? 'Einreihen' : 'Queue');
  const input = page.getByTestId('chat-composer');
  await input.fill('Keep this draft');
  for (const action of [steer, queue, stop]) {
    await expect(action).toBeEnabled();
    const rect = await box(action);
    expect(rect.left).toBeGreaterThanOrEqual(0);
    expect(rect.right).toBeLessThanOrEqual(page.viewportSize()!.width);
  }
  expect((await box(steer)).right).toBeLessThanOrEqual((await box(queue)).left);
  expect((await box(queue)).right).toBeLessThanOrEqual((await box(stop)).left);
  if (phone) {
    await input.press('Enter');
    await expect(input).toHaveValue('Keep this draft\n');
  } else {
    await expect(steer).toHaveAttribute('aria-keyshortcuts', 'Enter');
  }
});
