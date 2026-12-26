/**
 * Regenerates the pictures and the PDF the job-result lane serves as
 * evidence, from the pages beside this file. Run by hand after changing one:
 * `node e2e/job-result/content/make-content.mjs`.
 */
import {fileURLToPath, pathToFileURL} from 'node:url';
import {resolve} from 'node:path';
import {readFileSync} from 'node:fs';
import {chromium} from '@playwright/test';
import {marked} from 'marked';

const here = fileURLToPath(new URL('.', import.meta.url));
const page = (name) => pathToFileURL(resolve(here, name)).href;
const browser = await chromium.launch();
const shots = [
  ['desktop-light.png', 'membership.html', 1440, 900, 'light', false],
  ['desktop-dark.png', 'membership.html', 1440, 900, 'dark', false],
  ['phone.png', 'membership.html', 390, 844, 'light', false],
  ['full-page.png', 'membership.html', 1024, 768, 'light', true],
  ['opening-hours.png', 'opening-hours.html', 1440, 900, 'light', false],
  // As a phone takes it: twice the pixels.
  ['opening-hours-phone.png', 'opening-hours.html', 390, 844, 'light', true, 2],
  ['gift-option.png', 'gift-option.html', 1440, 900, 'light', false],
  ['before.png', 'membership-before.html', 1440, 900, 'light', false],
];
await Promise.all(
  shots.map(async ([file, source, width, height, colorScheme, fullPage, deviceScaleFactor = 1]) => {
    const context = await browser.newContext({viewport: {width, height}, colorScheme, deviceScaleFactor});
    const tab = await context.newPage();
    await tab.goto(page(source));
    await tab.screenshot({path: resolve(here, file), fullPage});
    await context.close();
  }),
);
const tab = await browser.newPage();
await tab.setContent(
  `<style>body{font:12pt/1.5 Inter,sans-serif;color:#222}table{border-collapse:collapse;width:100%}td,th{padding:6px;border-bottom:1px solid #ccc;text-align:left}</style>` +
    marked.parse(readFileSync(resolve(here, 'report.md'), 'utf8')),
);
await tab.pdf({path: resolve(here, 'report.pdf'), format: 'A4', margin: {top: '22mm', bottom: '22mm', left: '20mm', right: '20mm'}});
await browser.close();
