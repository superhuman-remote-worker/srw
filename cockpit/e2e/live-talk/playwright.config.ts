import {defineConfig, devices} from '@playwright/test';
import {mkdirSync, writeFileSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {SPOKEN_HZ, wav} from './sound';

const baseURL = process.env['LIVE_TALK_E2E_BASE_URL'] || 'http://127.0.0.1:4176';

/** What Chromium's microphone hears: a WAV file, read in a loop. */
const SPEECH = join(tmpdir(), 'srw-live-talk-e2e', 'speech.wav');
mkdirSync(join(SPEECH, '..'), {recursive: true});
writeFileSync(SPEECH, wav(SPOKEN_HZ, 1));

const MICROPHONE = {
  launchOptions: {
    args: [
      '--use-fake-device-for-media-stream',
      '--use-fake-ui-for-media-stream',
      `--use-file-for-fake-audio-capture=${SPEECH}`,
    ],
  },
};

/** The bar's sizes: a desktop, a small laptop and the narrowest phone, in both languages. */
const SIZES = [
  {name: 'desktop-1440', viewport: {width: 1440, height: 900}},
  {name: 'desktop-1440-de', viewport: {width: 1440, height: 900}, locale: 'de-DE'},
  {name: 'laptop-1024-de', viewport: {width: 1024, height: 700}, locale: 'de-DE'},
  {name: 'phone-375', viewport: {width: 375, height: 667}, touch: true},
  {name: 'phone-375-de', viewport: {width: 375, height: 667}, touch: true, locale: 'de-DE'},
] as const;

/**
 * Browser gate for a live talk from the Cockpit: the real production build
 * against a fake voice gateway (fixture-server.mjs). Chromium has a microphone
 * that reads a WAV file; Firefox and WebKit get one made of a sine in the page.
 */
export default defineConfig({
  testDir: '.',
  timeout: 45_000,
  expect: {timeout: 10_000},
  fullyParallel: false,
  workers: 1,
  retries: process.env['CI'] ? 1 : 0,
  reporter: [['list']],
  outputDir: '../../test-results/live-talk',
  use: {
    baseURL,
    serviceWorkers: 'block',
    trace: 'retain-on-failure',
    screenshot: 'only-on-failure',
    viewport: {width: 1440, height: 900},
  },
  webServer: {
    command: 'node e2e/live-talk/fixture-server.mjs',
    cwd: process.cwd(),
    url: `${baseURL}/__e2e/health`,
    reuseExistingServer: false,
    timeout: 20_000,
  },
  projects: [
    {
      name: 'chromium',
      testMatch: ['live-talk.spec.ts', 'live-talk-direct.spec.ts', 'live-talk-alone.spec.ts'],
      use: {...devices['Desktop Chrome'], ...MICROPHONE},
    },
    {
      name: 'firefox',
      testMatch: ['live-talk.spec.ts', 'live-talk-direct.spec.ts'],
      use: {
        ...devices['Desktop Firefox'],
        // Without a sound card Firefox never starts an AudioContext, where the
        // other two play into nothing. This is its own stand-in for one.
        launchOptions: {firefoxUserPrefs: {'media.cubeb.force_mock_context': true}},
      },
    },
    {name: 'webkit', testMatch: ['live-talk.spec.ts', 'live-talk-direct.spec.ts'], use: {...devices['Desktop Safari']}},
    ...SIZES.map((size) => ({
      name: `layout-${size.name}`,
      testMatch: [
        'live-talk-layout.spec.ts', 'voice-defaults.spec.ts', 'voice-models.spec.ts', 'voice-pipelines.spec.ts', 'voice-stages.spec.ts',
        'voice-talk.spec.ts', 'voice-tests.spec.ts',
      ],
      use: {
        ...devices['touch' in size ? 'Pixel 5' : 'Desktop Chrome'],
        viewport: size.viewport,
        hasTouch: 'touch' in size,
        isMobile: 'touch' in size,
        locale: 'locale' in size ? size.locale : 'en-US',
        ...MICROPHONE,
      },
    })),
  ],
});
