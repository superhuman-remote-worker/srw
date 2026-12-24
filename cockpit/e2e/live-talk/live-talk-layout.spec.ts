import type {Page} from '@playwright/test';
import {bar, call, callButton, expect, gateway, inBar, open, test} from './harness';

/**
 * The bar of a running talk at the sizes and in the languages it must hold,
 * with the longest name an automation may have. LIVE_TALK_CAPTURE=<directory>
 * also keeps a picture of every state.
 */

const LONG_NAME =
  'Front desk and concierge of the Grand Hotel by the lake, evenings, weekends and public holidays (2026/2027)';
const THEMES = {light: 'travertine', dark: 'senate'} as const;
const WORDS = {
  'en-US': {
    call: 'Call', end: 'End', interrupt: 'Interrupt', mute: 'Mute', cancel: 'Cancel', close: 'Close',
    transcript: 'Show transcript', assistant: 'AI assistant',
  },
  'de-DE': {
    call: 'Anrufen', end: 'Beenden', interrupt: 'Unterbrechen', mute: 'Stummschalten', cancel: 'Abbrechen',
    close: 'Schließen', transcript: 'Transkript zeigen', assistant: 'KI-Assistent',
  },
};
const LINES = [
  ['user', 'Good evening, is the pool still open, and can we have breakfast a little earlier tomorrow?'],
  ['assistant', 'Good evening. The pool is open until ten.'],
  ['assistant', ' Breakfast starts at half past six; I can have a table ready for you at six.'],
  ['user', 'Six would be perfect. The booking runs under Donaudampfschifffahrtsgesellschaftskapitän.'],
  ['assistant', 'Done: a table for two at six.'],
];

async function picture(page: Page, name: string): Promise<void> {
  const directory = process.env['LIVE_TALK_CAPTURE'];
  if (!directory) return;
  // Not in the middle of a fade from one page or state to the next.
  await page.evaluate(() =>
    Promise.all(
      document
        .getAnimations()
        .filter((animation) => Number.isFinite(animation.effect?.getComputedTiming().endTime))
        .map((animation) => animation.finished.catch(() => null)),
    ),
  );
  await page.screenshot({path: `${directory}/${test.info().project.name.replace('layout-', '')}-${name}.png`});
}

/** Everything in the bar is on the screen, nothing lies over another, and the page keeps the rest. */
async function assertLayout(page: Page, state: string): Promise<void> {
  const viewport = page.viewportSize()!;
  const found = await page.evaluate(() => {
    const box = (element: Element) => {
      const {left, right, top, bottom, width, height} = element.getBoundingClientRect();
      return {name: element.textContent?.trim() || element.getAttribute('aria-label'), left, right, top, bottom, width, height};
    };
    const section = document.querySelector('app-live-talk-bar section')!;
    return {
      sideways: document.documentElement.scrollWidth - innerWidth,
      bar: box(section.querySelector('.bar')!),
      parts: [...section.querySelectorAll('.bar button, .bar a, .bar .name, .bar app-badge, .bar .status')].map(box),
      buttons: [...section.querySelectorAll('.controls button')].map(box),
      outcomeCut: [...section.querySelectorAll('.outcome, .note')].some((e) => e.scrollWidth > e.clientWidth + 1),
      page: box(document.querySelector('.route-content')!),
      section: box(section),
    };
  });
  const at = `${state} at ${viewport.width}x${viewport.height}`;
  expect(found.sideways, `${at}: the page scrolls sideways`).toBeLessThanOrEqual(0);
  for (const part of found.parts) {
    expect(part.left, `${at}: "${part.name}" is cut on the left`).toBeGreaterThanOrEqual(found.bar.left);
    expect(part.right, `${at}: "${part.name}" is cut on the right`).toBeLessThanOrEqual(found.bar.right);
    expect(part.bottom, `${at}: "${part.name}" leaves the bar`).toBeLessThanOrEqual(found.bar.bottom + 1);
  }
  for (const [i, a] of found.parts.entries()) {
    for (const b of found.parts.slice(i + 1)) {
      const over = Math.min(a.right, b.right) - Math.max(a.left, b.left) > 1 && Math.min(a.bottom, b.bottom) - Math.max(a.top, b.top) > 1;
      expect(over, `${at}: "${a.name}" lies over "${b.name}"`).toBe(false);
    }
  }
  if (viewport.width <= 768) {
    for (const button of found.buttons) {
      expect(button.height, `${at}: "${button.name}" is too small for a finger`).toBeGreaterThanOrEqual(44);
      expect(button.width, `${at}: "${button.name}" is too small for a finger`).toBeGreaterThanOrEqual(44);
    }
  }
  expect(found.outcomeCut, `${at}: a sentence is cut`).toBe(false);
  // The page starts under the bar and still ends at the bottom of the screen.
  expect(found.page.top, `${at}: the bar covers the page`).toBeGreaterThanOrEqual(found.section.bottom - 1);
  expect(Math.abs(found.page.bottom - viewport.height), `${at}: the page is pushed out`).toBeLessThanOrEqual(1);
}

for (const [look, theme] of Object.entries(THEMES)) {
  test(`a talk, ${look}`, async ({page}, {project}) => {
    const words = WORDS[(project.use.locale ?? 'en-US') as keyof typeof WORDS];
    // Hold the start back, to see the talk being set up.
    let go = () => undefined as void;
    const held = new Promise<void>((resolve) => (go = resolve));
    await page.route('**/live-sessions', async (route) => {
      await held;
      await route.continue();
    });
    await open(page, {scenario: {name: LONG_NAME}, theme});
    await expect(callButton(page, words.call)).toBeVisible();
    await picture(page, `${look}-1-call-button`);
    await callButton(page, words.call).click();
    await expect(inBar(page, words.cancel)).toBeVisible();
    await expect(bar(page).getByText(words.assistant, {exact: true})).toBeVisible();
    await expect(bar(page).locator('.note')).toBeVisible();
    await assertLayout(page, 'connecting');
    await picture(page, `${look}-2-connecting`);

    go();
    await expect(inBar(page, words.end)).toBeVisible();
    await assertLayout(page, 'listening');
    await picture(page, `${look}-3-listening`);

    for (const [i, [speaker, text]] of LINES.entries()) {
      await gateway(page, {do: 'say', message: {type: 'transcript', id: `${i}`, speaker, text, final: true}});
    }
    await gateway(page, {do: 'say', message: {type: 'state', state: 'speaking'}});
    await gateway(page, {do: 'tone', hz: 700, ms: 8000});
    await gateway(page, {do: 'say', message: {type: 'error', code: 'stage_failed', message: 'x', fatal: false}});
    await expect(inBar(page, words.interrupt)).toBeEnabled();
    await expect(bar(page).locator('.problem')).toBeVisible();
    await assertLayout(page, 'speaking');
    await inBar(page, words.transcript).click();
    await expect(bar(page).locator('.transcript-bubble')).toHaveCount(4);
    const panel = (await bar(page).locator('.panel').boundingBox())!;
    const viewport = page.viewportSize()!;
    expect(panel.x).toBeGreaterThanOrEqual(0);
    expect(panel.x + panel.width).toBeLessThanOrEqual(viewport.width);
    expect(panel.y + panel.height, 'the transcript ends on the screen').toBeLessThanOrEqual(viewport.height);
    await picture(page, `${look}-4-speaking-transcript`);

    await gateway(page, {do: 'finish', reason: 'voice_failed', code: 1011});
    await expect(inBar(page, words.close)).toBeVisible();
    await assertLayout(page, 'ended');
    await picture(page, `${look}-5-ended`);
  });

  test(`a start that is refused, ${look}`, async ({page}, {project}) => {
    const words = WORDS[(project.use.locale ?? 'en-US') as keyof typeof WORDS];
    // The longest reason there is.
    await open(page, {
      scenario: {name: LONG_NAME, refusal: {status: 409, detail: {code: 'no_live_voice_model', message: 'x'}}},
      theme,
    });
    await callButton(page, words.call).click();
    await expect(inBar(page, words.close)).toBeVisible();
    await assertLayout(page, 'refused');
    await picture(page, `${look}-6-refused`);
  });
}

test('a muted talk on the page of its job', async ({page}, {project}) => {
  const words = WORDS[(project.use.locale ?? 'en-US') as keyof typeof WORDS];
  await call(page, {scenario: {name: LONG_NAME}}, words);
  await inBar(page, words.mute).click();
  await inBar(page, words.transcript).click();
  await bar(page).locator('.panel a').click();
  // The card of the call says what the transcript said; that got out of its way.
  await expect(page.locator('app-job-live-session-card')).toBeVisible();
  await expect(bar(page).locator('.panel')).toHaveCount(0);
  await assertLayout(page, 'muted');
  await picture(page, 'light-7-muted-on-the-job');
});
