import {APIRequestContext, Frame, Page, expect, test} from '@playwright/test';

const BASE_URL = 'http://127.0.0.1:4173';
const THREAD_ID = '11111111-1111-4111-8111-111111111111';
const WRAPPER_PATH = `/sessions/${THREAD_ID}/canvas`;
const STATIC_OUTER_FRAME = 'app-canvas-html-renderer > iframe';
// A descendant: on a fixed stage the frame sits inside the stage box.
const INTERACTIVE_OUTER_FRAME = 'app-canvas-interactive-html-renderer iframe';

interface FixtureState {
  requests: Array<{path: string}>;
}

test.describe('File-backed HTML Canvas production-browser conformance', () => {
  test.beforeEach(async ({context}) => {
    await context.addCookies([
      {
        name: 'srw_session',
        value: 'file-canvas-parent-session',
        url: BASE_URL,
        httpOnly: true,
        sameSite: 'Lax',
      },
      {
        name: 'canvas_parent_canary',
        value: 'must-not-reach-opaque-frame',
        url: BASE_URL,
        sameSite: 'Lax',
      },
    ]);
  });

  test('renders sanitized static HTML and preserves rewritten native fragments', async ({
    page,
    request,
  }) => {
    await resetFixture(request, 'file-static');
    await openFileCanvas(page, STATIC_OUTER_FRAME, '#user-content-static-marker');

    const outer = page.locator(STATIC_OUTER_FRAME);
    const inner = page.frameLocator(STATIC_OUTER_FRAME).locator('iframe');
    await expect(outer).toHaveAttribute('sandbox', '');
    await expect(inner).toHaveAttribute('sandbox', '');
    await expect(inner).not.toHaveAttribute('src', /.+/);

    const frame = await nestedCanvasFrame(page, STATIC_OUTER_FRAME);
    expect(await frame.evaluate(() => document.baseURI)).toBe('about:srcdoc');
    expect(await frame.locator('head > base').getAttribute('href')).toBe('about:srcdoc');
    expect(await frame.locator('head > base').getAttribute('target')).toBe('_self');
    expect(
      await frame
        .locator('#user-content-static-marker')
        .evaluate(element => getComputedStyle(element).backgroundColor),
    ).toBe('rgb(18, 52, 86)');
    expect(await frame.locator('#static-script-control').count()).toBe(0);
    expect(await frame.locator('script').count()).toBe(0);
    expect(await frame.evaluate(() => document.body.dataset['scriptRan'] ?? null)).toBeNull();

    const jump = frame.locator('#user-content-static-jump');
    await expect(jump).toHaveAttribute('href', '#user-content-static-target');
    await jump.click();
    await expect
      .poll(() => frame.evaluate(() => location.hash))
      .toBe('#user-content-static-target');
    await expect(frame.locator('#user-content-static-target')).toHaveText('Static fragment target');
  });

  test('renders interactive HTML while retaining opaque isolation and no egress', async ({
    context,
    page,
    request,
  }) => {
    await resetFixture(request, 'file-interactive');
    await installCanvasParentBasePolicy(page);
    const escapedRequests: string[] = [];
    await context.route(/^https:\/\/canvas-egress\.invalid\//, async route => {
      escapedRequests.push(route.request().url());
      await route.abort('blockedbyclient');
    });
    await openFileCanvas(page, INTERACTIVE_OUTER_FRAME, '#interactive-marker');

    const outer = page.locator(INTERACTIVE_OUTER_FRAME);
    const inner = page.frameLocator(INTERACTIVE_OUTER_FRAME).locator('iframe');
    await expect(outer).toHaveAttribute('sandbox', 'allow-scripts');
    await expect(inner).toHaveAttribute('sandbox', 'allow-scripts');
    await expect(inner).not.toHaveAttribute('src', /.+/);
    await expect(inner).toHaveAttribute(
      'allow',
      "camera 'none'; microphone 'none'; geolocation 'none'; " +
        "clipboard-read 'none'; clipboard-write 'none'",
    );

    const outerFrame = await directFrame(page, INTERACTIVE_OUTER_FRAME);
    const wrapperPolicy = await outerFrame
      .locator('meta[http-equiv="Content-Security-Policy"]')
      .getAttribute('content');
    expect(wrapperPolicy).toContain("script-src 'unsafe-inline'");
    expect(wrapperPolicy).toContain('base-uri about:');
    expect(wrapperPolicy).toContain("frame-src 'none'");

    const frame = await nestedCanvasFrame(page, INTERACTIVE_OUTER_FRAME);
    expect(await frame.evaluate(() => document.baseURI)).toBe('about:srcdoc');
    expect(await frame.locator('head > base').first().getAttribute('href')).toBe('about:srcdoc');
    expect(await frame.locator('head > base').first().getAttribute('target')).toBe('_self');
    expect(await frame.evaluate(() => document.body.dataset['scriptReady'])).toBe('yes');
    expect(
      await frame.locator('body').evaluate(element => getComputedStyle(element).backgroundColor),
    ).toBe('rgb(18, 52, 86)');

    await frame.locator('#interactive-action').click();
    await expect(frame.locator('#interactive-result')).toHaveText('clicked');
    await frame.locator('#interactive-jump').click();
    await expect.poll(() => frame.evaluate(() => location.hash)).toBe('#interactive-target');
    await expect(frame.locator('#interactive-target')).toHaveText('Interactive fragment target');

    const isolation = await frame.evaluate(() => {
      let parentReadable = true;
      try {
        void window.parent.document.body;
      } catch {
        parentReadable = false;
      }
      let storageReadable = true;
      try {
        void localStorage.length;
      } catch {
        storageReadable = false;
      }
      let cookie: string | null = null;
      try {
        cookie = document.cookie;
      } catch {
        cookie = null;
      }
      return {parentReadable, storageReadable, cookie};
    });
    expect(isolation.parentReadable).toBe(false);
    expect(isolation.storageReadable).toBe(false);
    expect(isolation.cookie === null || isolation.cookie === '').toBe(true);

    const egressUrl = 'https://canvas-egress.invalid/probe';
    expect(
      await frame.evaluate(async url => {
        try {
          await fetch(url);
          return false;
        } catch {
          return true;
        }
      }, egressUrl),
    ).toBe(true);
    expect(
      await frame.evaluate(url => {
        try {
          return window.open(url) === null;
        } catch {
          return true;
        }
      }, egressUrl),
    ).toBe(true);
    expect(escapedRequests).toEqual([]);

    await frame.evaluate(url => {
      for (const base of document.querySelectorAll('base')) base.remove();
      location.href = url;
    }, `${BASE_URL}/trusted-target?via=self-navigation`);
    await page.waitForTimeout(500);
    expect(
      (await fixtureState(request)).requests.filter(entry => entry.path === '/trusted-target'),
    ).toEqual([]);
  });

  test('draws the charts skill page: SVG, values on hover and by keyboard, no egress', async ({
    context,
    request,
  }) => {
    await resetFixture(request, 'file-chart');
    // Actual refusals only; Chromium also notes the CSP's own `webrtc`
    // directive as unrecognized, which blocks nothing.
    const violations: string[] = [];
    context.on('console', message => {
      if (/refused to|settings blocked/i.test(message.text())) violations.push(message.text());
    });
    // Any request a Canvas frame makes is an escape; the Cockpit shell's own
    // assets (its web fonts) come from the top-level page and do not count.
    const escapedRequests: string[] = [];
    await context.route(
      url => !url.href.startsWith(BASE_URL),
      async route => {
        let fromCanvas = false;
        try {
          const frame = route.request().frame();
          fromCanvas = frame.parentFrame() !== null;
        } catch {
          fromCanvas = false;
        }
        if (fromCanvas) escapedRequests.push(route.request().url());
        await route.abort('blockedbyclient');
      },
    );

    for (const width of [1400, 400]) {
      const page = await context.newPage();
      await page.setViewportSize({width, height: 900});
      await openFileCanvas(page, INTERACTIVE_OUTER_FRAME, '#plot svg');
      const frame = await nestedCanvasFrame(page, INTERACTIVE_OUTER_FRAME);

      await expect(frame.locator('#title')).toHaveText('Weekday lunch fell by a quarter from June');
      await expect(frame.locator('#plot svg rect')).toHaveCount(8);
      expect(await frame.evaluate(() => document.body.dataset['injected'] ?? null)).toBeNull();
      await expect(frame.locator('#source')).toContainText('</script>');
      expect(
        await frame.evaluate(
          () => document.documentElement.scrollWidth <= document.documentElement.clientWidth,
        ),
      ).toBe(true);
      // The page fits the pane like a shared screen: title, plot and source
      // are on the first screen; the numbers follow below.
      expect(
        await frame.evaluate(
          () => document.querySelector('#source')!.getBoundingClientRect().bottom <= window.innerHeight,
        ),
      ).toBe(true);
      const smallest = await frame.evaluate(() =>
        Math.min(
          ...Array.from(document.querySelectorAll('text, p, li, h1, summary')).map(node =>
            parseFloat(getComputedStyle(node).fontSize),
          ),
        ),
      );
      expect(smallest).toBeGreaterThanOrEqual(12);

      // A real pointer over the last bar. On a fixed stage the frame is scaled
      // with a CSS transform, which locator.hover({position}) does not map in
      // Chromium, so the point is computed from the frame's on-screen box, and
      // retried while the stage settles on its scale.
      await expect(async () => {
        const outer = await page.locator(INTERACTIVE_OUTER_FRAME).boundingBox();
        expect(outer).not.toBeNull();
        const plotBox = await frame.evaluate(() => {
          const r = document.querySelector('#plot svg')!.getBoundingClientRect();
          return {x: r.left, y: r.top, width: r.width, height: r.height, viewport: window.innerWidth};
        });
        const scale = outer!.width / plotBox.viewport;
        const pointX = outer!.x + (plotBox.x + plotBox.width - 30) * scale;
        const pointY = outer!.y + (plotBox.y + plotBox.height / 2) * scale;
        // In steps, like a hand: one jump into the nested frame only sets :hover.
        await page.mouse.move(pointX - 40, pointY, {steps: 4});
        await page.mouse.move(pointX, pointY, {steps: 4});
        await expect(frame.locator('#tip')).toBeVisible({timeout: 1_000});
      }).toPass({timeout: 15_000});
      await expect(frame.locator('#tip')).toContainText('26.8 covers per day');

      await frame.locator('#plot').focus();
      await frame.locator('#plot').press('Home');
      await expect(frame.locator('#live')).toHaveText('Jan: Lunch 38.1 covers per day');
      await frame.locator('#plot').press('ArrowRight');
      await expect(frame.locator('#live')).toHaveText('Feb: Lunch 37.2 covers per day');
      await page.close();
    }

    expect(escapedRequests).toEqual([]);
    expect(violations).toEqual([]);
  });

  test('the chart page follows the Cockpit theme, not the operating system', async ({
    browserName,
    context,
    request,
  }) => {
    test.skip(
      browserName === 'webkit',
      'Safari resolves prefers-color-scheme to the system setting inside iframes',
    );
    // Playwright emulates a light scheme by default, and in Chromium that
    // emulation overrides prefers-color-scheme in every frame, masking the
    // iframe's own value: reset it, so the headless browser's light setting
    // stays and only the Cockpit theme can make the page dark.
    await resetFixture(request, 'file-chart');
    for (const [theme, dark] of [
      ['senate', true],
      ['travertine', false],
    ] as const) {
      const page = await context.newPage();
      await page.emulateMedia({colorScheme: null});
      await page.addInitScript(value => localStorage.setItem('cockpit:theme', value), theme);
      await openFileCanvas(page, INTERACTIVE_OUTER_FRAME, '#plot svg');
      await expect(page.locator(INTERACTIVE_OUTER_FRAME)).toHaveCSS(
        'color-scheme',
        dark ? 'dark' : 'light',
      );
      const frame = await nestedCanvasFrame(page, INTERACTIVE_OUTER_FRAME);
      expect(
        await frame.evaluate(() => matchMedia('(prefers-color-scheme: dark)').matches),
      ).toBe(dark);
      expect(
        await frame.locator('body').evaluate(element => getComputedStyle(element).backgroundColor),
      ).toBe(dark ? 'rgb(28, 28, 34)' : 'rgb(255, 255, 255)');
      await page.close();
    }
  });

  test('blocks meta refresh after hostile content removes the fragment base', async ({
    page,
    request,
  }) => {
    await resetFixture(request, 'file-interactive');
    await openFileCanvas(page, INTERACTIVE_OUTER_FRAME, '#interactive-marker');
    const frame = await nestedCanvasFrame(page, INTERACTIVE_OUTER_FRAME);

    await frame.evaluate(url => {
      for (const base of document.querySelectorAll('base')) base.remove();
      const refresh = document.createElement('meta');
      refresh.httpEquiv = 'refresh';
      refresh.content = `0;url=${url}`;
      document.head.append(refresh);
    }, `${BASE_URL}/trusted-target?via=meta-refresh`);
    await page.waitForTimeout(500);

    expect(
      (await fixtureState(request)).requests.filter(entry => entry.path === '/trusted-target'),
    ).toEqual([]);
  });
});

async function resetFixture(request: APIRequestContext, scenario: string): Promise<void> {
  const response = await request.post('/__e2e/reset', {data: {scenario}});
  expect(response.ok()).toBe(true);
}

async function fixtureState(request: APIRequestContext): Promise<FixtureState> {
  const response = await request.get('/__e2e/state');
  expect(response.ok()).toBe(true);
  return (await response.json()) as FixtureState;
}

async function openFileCanvas(
  page: Page,
  outerSelector: string,
  markerSelector: string,
): Promise<void> {
  await page.goto(WRAPPER_PATH, {waitUntil: 'load'});
  await expect(page.locator(outerSelector)).toBeVisible();
  await expect(
    page.frameLocator(outerSelector).frameLocator('iframe').locator(markerSelector),
  ).toBeVisible();
}

async function installCanvasParentBasePolicy(page: Page): Promise<void> {
  await page.route(
    `${BASE_URL}${WRAPPER_PATH}`,
    async route => {
      const response = await route.fetch();
      const headers = response.headers();
      headers['content-security-policy'] =
        `${headers['content-security-policy']}; base-uri 'self' about:`;
      await route.fulfill({response, headers});
    },
    {times: 1},
  );
}

async function directFrame(page: Page, selector: string): Promise<Frame> {
  const handle = await page.locator(selector).elementHandle();
  const frame = await handle?.contentFrame();
  expect(frame).not.toBeNull();
  return frame!;
}

async function nestedCanvasFrame(page: Page, outerSelector: string): Promise<Frame> {
  const outer = await directFrame(page, outerSelector);
  const innerHandle = await outer.locator('iframe').elementHandle();
  const inner = await innerHandle?.contentFrame();
  expect(inner).not.toBeNull();
  return inner!;
}
