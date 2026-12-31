import {defineConfig, devices} from '@playwright/test';

const baseURL = process.env['LEGION_E2E_BASE_URL'] || 'http://127.0.0.1:4175';

/**
 * Sizes the New chat screen is gated at (legion_view_on_the_new_chat_landing.md
 * § Work packages, WP3): two phones, a short and a common laptop, a desktop,
 * and German on the narrowest phone and the shortest laptop (German runs
 * longer: the title, the header's Settings label, the legend).
 *
 * `devices['Desktop Chrome']` carries its own 1280x720 viewport, so every
 * project sets `viewport` AFTER the spread (see e2e/cloud-review).
 */
const SIZES = [
  {name: 'phone-375', viewport: {width: 375, height: 667}, touch: true},
  {name: 'phone-375-de', viewport: {width: 375, height: 667}, touch: true, locale: 'de-DE'},
  {name: 'phone-390', viewport: {width: 390, height: 844}, touch: true},
  {name: 'laptop-1280x700', viewport: {width: 1280, height: 700}},
  {name: 'laptop-1280x700-de', viewport: {width: 1280, height: 700}, locale: 'de-DE'},
  {name: 'laptop-1280x800', viewport: {width: 1280, height: 800}},
  {name: 'desktop-1440', viewport: {width: 1440, height: 900}},
] as const;

/** Sizes a live session's header is checked at. */
const LIVE_SIZES = [
  {name: 'desktop-1440', viewport: {width: 1440, height: 900}},
  {name: 'desktop-1440-de', viewport: {width: 1440, height: 900}, locale: 'de-DE'},
  {name: 'phone-375', viewport: {width: 375, height: 667}, touch: true},
  {name: 'phone-375-de', viewport: {width: 375, height: 667}, touch: true, locale: 'de-DE'},
] as const;

/**
 * Browser gate for the legion view: the real production build against a
 * mocked API (fixture-server.mjs). Chromium only; it gates the landing, the
 * full view and the header across the sizes they must work at.
 */
export default defineConfig({
  testDir: '.',
  timeout: 45_000,
  expect: {timeout: 10_000},
  fullyParallel: false,
  workers: 1,
  forbidOnly: !!process.env['CI'],
  reporter: [['list']],
  outputDir: '../../test-results/legion',
  use: {
    baseURL,
    serviceWorkers: 'block',
    trace: 'retain-on-failure',
    screenshot: 'only-on-failure',
  },
  webServer: {
    command: 'node e2e/legion/fixture-server.mjs',
    cwd: process.cwd(),
    url: `${baseURL}/__e2e/health`,
    reuseExistingServer: false,
    timeout: 20_000,
  },
  projects: [
    {
      // Keyboard, pointer, the header's Settings, the read's failures, the
      // switch and reduced motion: on a desktop with a mouse.
      name: 'behaviour',
      testMatch: ['legion-behaviour.spec.ts'],
      use: {...devices['Desktop Chrome'], viewport: {width: 1440, height: 900}},
    },
    {
      // A phone with a touch screen: a tapped frame opens the full view at it.
      name: 'touch-390',
      testMatch: ['legion-touch.spec.ts'],
      use: {...devices['Desktop Chrome'], viewport: {width: 390, height: 844}, hasTouch: true, isMobile: true},
    },
    // Opening the live session at the message of a search result: where the
    // words stand on the screen, which jsdom cannot tell.
    ...[
      {name: 'open-at-message', viewport: {width: 1280, height: 800}, touch: false},
      {name: 'open-at-message-phone', viewport: {width: 390, height: 844}, touch: true},
    ].map(({name, viewport, touch}) => ({
      name,
      testMatch: ['open-at-message.spec.ts'],
      use: {...devices['Desktop Chrome'], viewport, hasTouch: touch, isMobile: touch},
    })),
    ...SIZES.map((size) => ({
      name: `layout-${size.name}`,
      testMatch: ['legion-layout.spec.ts'],
      use: {
        ...devices['Desktop Chrome'],
        viewport: size.viewport,
        hasTouch: 'touch' in size,
        isMobile: 'touch' in size,
        locale: 'locale' in size ? size.locale : 'en-US',
      },
    })),
    // The search dialog, over the New chat screen and a session.
    ...LIVE_SIZES.map((size) => ({
      name: `search-${size.name}`,
      testMatch: ['search-dialog.spec.ts'],
      use: {
        ...devices['Desktop Chrome'],
        viewport: size.viewport,
        hasTouch: 'touch' in size,
        isMobile: 'touch' in size,
        locale: 'locale' in size ? size.locale : 'en-US',
      },
    })),
    // A live session's composer and header (WP5): the Settings button beside the
    // projected Canvas and browser toggles, ⋮ and Disconnect, at the widest
    // and the narrowest size, in English and in German.
    ...LIVE_SIZES.map((size) => ({
      name: `live-${size.name}`,
      testMatch: ['legion-live-header.spec.ts', 'session-composer.spec.ts', 'settings-model-change.spec.ts'],
      use: {
        // DeviceCapabilitiesService reads the user agent for Enter behaviour.
        ...devices['touch' in size ? 'Pixel 5' : 'Desktop Chrome'],
        viewport: size.viewport,
        hasTouch: 'touch' in size,
        isMobile: 'touch' in size,
        locale: 'locale' in size ? size.locale : 'en-US',
      },
    })),
  ],
});
