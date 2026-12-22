import {defineConfig, devices} from '@playwright/test';

const PORT = process.env['JOB_RESULT_E2E_PORT'] || '4176';
const baseURL = `http://127.0.0.1:${PORT}`;

/** `devices['Desktop Chrome']` carries its own viewport: set it AFTER the spread. */
const SIZES = [
  {name: 'phone-360', viewport: {width: 360, height: 640}, touch: true},
  {name: 'phone-390-de', viewport: {width: 390, height: 844}, touch: true, locale: 'de-DE'},
  {name: 'tablet-768', viewport: {width: 768, height: 1024}},
  {name: 'laptop-1280', viewport: {width: 1280, height: 720}},
  {name: 'laptop-1280-de', viewport: {width: 1280, height: 720}, locale: 'de-DE'},
  {name: 'desktop-1920', viewport: {width: 1920, height: 1080}},
] as const;

/**
 * Browser gate for the job result page: the production build against a mocked
 * API (fixture-server.mjs). Behaviour runs once on a desktop; the layout
 * checks run at every size, in German where it runs longest.
 */
export default defineConfig({
  testDir: '.',
  timeout: 30_000,
  expect: {timeout: 7_000},
  // One fixture server holds one set of jobs, and tests decide on them.
  fullyParallel: false,
  workers: 1,
  forbidOnly: !!process.env['CI'],
  reporter: [['list']],
  outputDir: '../../test-results/job-result',
  use: {
    baseURL,
    channel: 'chromium',
    serviceWorkers: 'block',
    trace: 'retain-on-failure',
    screenshot: 'only-on-failure',
  },
  webServer: {
    command: 'node e2e/job-result/fixture-server.mjs',
    cwd: process.cwd(),
    url: `${baseURL}/__e2e/health`,
    reuseExistingServer: false,
    timeout: 20_000,
  },
  projects: [
    {
      name: 'behaviour',
      testMatch: ['job-result.spec.ts'],
      use: {...devices['Desktop Chrome'], viewport: {width: 1440, height: 900}},
    },
    ...SIZES.map((size) => ({
      name: `layout-${size.name}`,
      testMatch: ['job-result-layout.spec.ts'],
      use: {
        ...devices['Desktop Chrome'],
        viewport: size.viewport,
        hasTouch: 'touch' in size,
        isMobile: 'touch' in size,
        locale: 'locale' in size ? size.locale : 'en-US',
      },
    })),
  ],
});
