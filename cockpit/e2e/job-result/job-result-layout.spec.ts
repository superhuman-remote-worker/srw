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
    // At the end of the page the decision rests below the last row, not on it.
    const rests = await page.evaluate(() => {
      document.querySelector('.scroll')!.scrollTo(0, 99999);
      const dock = document.querySelector('.dock')?.getBoundingClientRect();
      const details = document.querySelector('[data-testid=result-details]')!.getBoundingClientRect();
      return !dock || dock.top >= details.bottom;
    });
    expect(rests).toBe(true);
  });
}

test('the first screen says what the agent did and shows the work', async ({page}, info) => {
  await openResult(page, JOB.ready);
  await expect(page.locator('.viewer .picture img')).toBeVisible();
  const {width, height} = info.project.use.viewport!;
  const wide = width >= 1280;
  await expect(page.locator('.verdict-title')).toBeInViewport({ratio: 1});
  const boxes = await page.evaluate(() => {
    const box = (selector: string) => {
      const {left, right, top, bottom} = document.querySelector(selector)!.getBoundingClientRect();
      return {left, right, top, bottom};
    };
    return {
      scroll: box('.scroll'), dock: box('.dock'), stage: box('.viewer .stage'), desk: box('.desk'),
      summary: box('[data-testid=result-summary]'), checks: box('[data-testid=result-checks] summary'),
    };
  });
  // The bar is the window's lower edge, from side to side.
  expect(Math.abs(boxes.dock.bottom - boxes.scroll.bottom)).toBeLessThanOrEqual(1);
  expect([boxes.dock.left, Math.round(boxes.dock.right)]).toEqual([boxes.scroll.left, await page.evaluate(() => {
    const scroll = document.querySelector('.scroll')!;
    return Math.round(scroll.getBoundingClientRect().left + scroll.clientWidth);
  })]);
  expect(boxes.summary.bottom).toBeLessThanOrEqual(boxes.desk.top);
  // Checks stand beside the summary where there is room, else below the files.
  if (wide) {
    expect(boxes.checks.left).toBeGreaterThanOrEqual(boxes.summary.right);
    expect(boxes.checks.bottom).toBeLessThanOrEqual(boxes.desk.top);
  } else {
    expect(boxes.checks.top).toBeGreaterThanOrEqual(boxes.desk.bottom);
  }
  // The smallest phone holds the task and the verdict; the rest comes next.
  if (height <= 700 && width < 600) return;
  expect(boxes.summary.bottom).toBeLessThanOrEqual(boxes.dock.top);
  if (width < 600) return;
  // At least a quarter of the window is the work itself.
  expect(boxes.dock.top - boxes.stage.top).toBeGreaterThan(height / 4);
});

test('a result with problems says which on the first screen, and still shows the work', async ({page}, info) => {
  await openResult(page, JOB.problem);
  await expect(page.locator('.viewer')).toBeVisible();
  const {width, height} = info.project.use.viewport!;
  const [verdict, viewer, dock] = await Promise.all(
    [page.getByTestId('result-verdict'), page.locator('.viewer'), page.locator('.dock')].map((l) => l.boundingBox()),
  );
  if (width < 600 && height <= 700) return;
  expect(verdict!.y + verdict!.height).toBeLessThanOrEqual(dock!.y);
  if (width >= 1280) expect(dock!.y - viewer!.y).toBeGreaterThan(height / 5);
});
