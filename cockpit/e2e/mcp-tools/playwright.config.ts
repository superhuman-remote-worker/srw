import {defineConfig} from '@playwright/test';

// Reuse Cockpit's disposable production-build server and its signed-in fixture.
const baseURL = 'http://127.0.0.1:4189';

export default defineConfig({
  testDir: '.',
  outputDir: '../../test-results/mcp-tools',
  use: {baseURL, serviceWorkers: 'block', screenshot: 'only-on-failure'},
  webServer: {
    command: 'node e2e/legion/fixture-server.mjs',
    cwd: process.cwd(),
    env: {LEGION_E2E_PORT: '4189'},
    url: baseURL + '/__e2e/health',
  },
  projects: ['en', 'de-DE'].flatMap(locale =>
    [395, 1350].map(width => ({
      name: locale + '-' + width,
      use: {locale, viewport: {width, height: 920}},
    })),
  ),
});
