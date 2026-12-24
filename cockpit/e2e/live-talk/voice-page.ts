import type {Page} from '@playwright/test';
import de from '../../src/assets/i18n/de-DE.json';
import en from '../../src/assets/i18n/en.json';
import {expect, picture, test} from './harness';

/** What the specs of the page "Voice pipelines" share. */

export const THEMES = {light: 'travertine', dark: 'senate'} as const;
export const words = (): typeof en => (test.info().project.use.locale === 'de-DE' ? de : en);

/** Everything a person reads or presses is on the screen and whole. */
export async function assertLayout(page: Page, state: string): Promise<void> {
  const viewport = page.viewportSize()!;
  const found = await page.evaluate(() => {
    const root = document.querySelector('.route-content')!;
    const scrolls = (element: Element | null): boolean =>
      !!element && element !== root && (getComputedStyle(element).overflowX === 'auto' || scrolls(element.parentElement));
    const parts = [...root.querySelectorAll('button, a, input, textarea, select, label, h1, h2, p, td, li, small, [role="alert"]')]
      .filter((element) => element.getClientRects().length > 0 && !scrolls(element));
    const name = (element: Element) => (element.textContent?.trim() || element.getAttribute('aria-label') || element.id).slice(0, 60);
    return {
      sideways: document.documentElement.scrollWidth - innerWidth,
      outside: parts.filter((element) => {
        const {left, right} = element.getBoundingClientRect();
        return left < -0.5 || right > innerWidth + 0.5;
      }).map(name),
      cut: parts.filter((element) => !element.matches('input, textarea, select, button, label')
        && element.scrollWidth > element.clientWidth + 1 && getComputedStyle(element).display !== 'inline').map(name),
    };
  });
  const at = `${state} at ${viewport.width}x${viewport.height}`;
  expect(found.sideways, `${at}: the page scrolls sideways`).toBeLessThanOrEqual(0);
  expect(found.outside, `${at}: outside the screen`).toEqual([]);
  expect(found.cut, `${at}: cut off`).toEqual([]);
}

/** A picture of the whole form: its page scrolls inside the shell. */
export async function wholePicture(page: Page, name: string, height = 1500): Promise<void> {
  const size = page.viewportSize()!;
  await page.setViewportSize({width: size.width, height});
  await picture(page, name);
  await page.setViewportSize(size);
}
