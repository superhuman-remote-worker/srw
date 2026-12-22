import {expect, test as base, type Page} from '@playwright/test';

/** Mirrors `JOBS` in scenarios.mjs: Playwright loads specs as CJS and cannot import it. */
const id = (n: number) => `00000000-0000-4000-8000-00000000000${n}`;
export const JOB = {
  ready: id(1),
  report: id(2),
  problem: id(3),
  done: id(4),
  pause: id(5),
  vm: id(6),
  words: id(7),
  failing: id(8),
  working: id(9),
} as const;

export interface FixtureState {
  calls: string[];
  unmatched: string[];
  resumes: {feedback?: string}[];
}

export const fixtureState = (page: Page): Promise<FixtureState> =>
  page.request.get('/__e2e/state').then((response) => response.json());

/** Fails a test whose page called something the fixture has no answer for. */
export const test = base.extend<{allMocked: void}>({
  allMocked: [
    async ({page}, use) => {
      await page.request.post('/__e2e/reset', {data: {}});
      await use();
      expect((await fixtureState(page)).unmatched, 'API calls without a mock').toEqual([]);
    },
    {auto: true},
  ],
});
export {expect};

export interface OpenOptions {
  theme?: 'travertine' | 'senate';
  role?: 'viewer';
}

export async function openResult(page: Page, job: string | null, options: OpenOptions = {}): Promise<void> {
  if (options.role) await page.request.post('/__e2e/reset', {data: {role: options.role}});
  await page.addInitScript((theme) => {
    // The init script also runs in the sandboxed preview frames, which have no storage.
    try {
      localStorage.setItem('cockpit:theme', theme);
    } catch {}
  }, options.theme ?? 'travertine');
  await page.goto(job ? `/jobs/review?job=${job}` : '/jobs/review');
  await expect(page.locator('.title')).toBeVisible();
}
