import {JOB, expect, openResult, test} from './harness';

for (const [name, job] of Object.entries(JOB)) {
  test(`${name}: nothing spills out sideways or under the bar`, async ({page}) => {
    await openResult(page, job);
    const measured = await page.evaluate(() => {
      const scroller = document.querySelector('.scroll')!;
      const dock = document.querySelector('.dock')?.getBoundingClientRect();
      const scroll = scroller.getBoundingClientRect();
      return {
        pageOverflow: document.documentElement.scrollWidth - innerWidth,
        contentOverflow: scroller.scrollWidth - scroller.clientWidth,
        dockBelowContent: !dock || dock.top >= scroll.bottom - 1,
        dockInside: !dock || dock.bottom <= innerHeight + 1,
        // Buttons whose label is cut off.
        clipped: Array.from(document.querySelectorAll<HTMLElement>('.dock button, .bar button'))
          .filter((button) => button.scrollWidth > button.clientWidth + 1)
          .map((button) => button.textContent?.trim()),
      };
    });
    expect(measured).toEqual({
      pageOverflow: 0,
      contentOverflow: 0,
      dockBelowContent: true,
      dockInside: true,
      clipped: [],
    });
  });
}

test('the work is on the first screen', async ({page}, info) => {
  await openResult(page, JOB.ready);
  await expect(page.locator('.viewer .picture img')).toBeVisible();
  const stage = await page.locator('.viewer .stage').boundingBox();
  const height = info.project.use.viewport!.height;
  // At least a third of the window, or on a phone the start of the picture.
  const visible = height - 60 - stage!.y;
  expect(visible).toBeGreaterThan(info.project.use.viewport!.width < 600 ? 100 : height / 3);
});
