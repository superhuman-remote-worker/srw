import {JOB, expect, openResult, test} from './harness';

for (const [name, job] of Object.entries(JOB)) {
  test(`${name}: nothing spills out sideways, and the decision hides no last line`, async ({page}) => {
    await openResult(page, job);
    const measured = await page.evaluate(() => {
      const scroller = document.querySelector('.scroll')!;
      const dock = document.querySelector('.dock')?.getBoundingClientRect();
      return {
        pageOverflow: document.documentElement.scrollWidth - innerWidth,
        contentOverflow: scroller.scrollWidth - scroller.clientWidth,
        dockInside: !dock || (dock.top >= 0 && dock.bottom <= innerHeight + 1),
        // Buttons whose label is cut off.
        clipped: Array.from(document.querySelectorAll<HTMLElement>('.dock button, .bar button'))
          .filter((button) => button.scrollWidth > button.clientWidth + 1)
          .map((button) => button.textContent?.trim()),
      };
    });
    expect(measured).toEqual({
      pageOverflow: 0,
      contentOverflow: 0,
      dockInside: true,
      clipped: [],
    });
    // At the end of the page the decision rests above the last row, not on it.
    const rests = await page.evaluate(() => {
      document.querySelector('.scroll')!.scrollTo(0, 99999);
      const dock = document.querySelector('.dock')?.getBoundingClientRect();
      const details = document.querySelector('[data-testid=result-details]')!.getBoundingClientRect();
      return !dock || dock.bottom <= details.top;
    });
    expect(rests).toBe(true);
  });
}

test('the work is on the first screen', async ({page}, info) => {
  await openResult(page, JOB.ready);
  await expect(page.locator('.viewer .picture img')).toBeVisible();
  const {width, height} = info.project.use.viewport!;
  // The smallest phone holds the task and the verdict; the files come next.
  await expect(page.locator('.verdict-title')).toBeInViewport({ratio: 1});
  if (height <= 700 && width < 600) return;
  const stage = await page.locator('.viewer .stage').boundingBox();
  const dock = await page.locator('.dock').boundingBox();
  // At least a quarter of the window, under the task; on a phone the start of the picture.
  expect(dock!.y - stage!.y).toBeGreaterThan(width >= 600 ? height / 4 : 100);
});
