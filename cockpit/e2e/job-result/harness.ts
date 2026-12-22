import {expect, test as base, type Page} from '@playwright/test';

/** Mirrors `JOBS` in scenarios.mjs: Playwright loads specs as CJS and cannot import it. */
const id = (n: number) => `00000000-0000-4000-8000-00000000000${n}`;
/** Mirrors `JOB_IDS` in scenarios.mjs: Playwright loads specs as CJS and cannot import it. */
export const JOB = {
  ready: '7f3a9c52-1d4e-4b8a-9c06-2e5b8d71f034',
  report: 'c18e5b07-93fa-4d26-8b41-6a0f3e9d7c25',
  problem: '3d92e6f1-5a07-4c3b-a8e9-b17c40d5826f',
  done: 'e45b17a8-0c6d-4f92-b3d7-58a2c9f1e603',
  pause: '92a6d3c0-7e81-4a5f-86b2-d40e7b1f3c98',
  vm: '5bc0f748-2e39-4d71-9f5a-03c8e6a1b7d2',
  words: 'a80d4e63-f152-4b97-8c0e-7d29b5f3164a',
  failing: '16f7b92d-84c3-4e0a-b56f-e91d2a7c03b8',
  working: 'd2e91c5a-6b0f-47d8-a3c4-80f5b7e6192d',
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
