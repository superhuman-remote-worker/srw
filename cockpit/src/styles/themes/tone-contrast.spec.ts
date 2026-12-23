import {readFileSync} from 'node:fs';
import {fileURLToPath} from 'node:url';
import {dirname, join} from 'node:path';
import {describe, expect, it} from 'vitest';

// The label of a subtle badge or button sits on a tint of its own tone. The
// plain tone colour does not reach 4.5:1 (WCAG AA, body-size text) there in
// both themes, so the label is mixed toward --text-primary. jsdom resolves no
// custom properties and no color-mix: styles are read as text and computed.

const here = dirname(fileURLToPath(import.meta.url));
const read = (path: string) => readFileSync(join(here, path), 'utf8');
const config = read('_theme-config.scss');
const badge = read('../../app/ui/badge/badge.component.scss');
const button = read('../../app/ui/button/button.component.scss');

const THEMES = ['travertine', 'senate'] as const;
const ACCENTS = ['tyrian', 'porphyry', 'graphite'] as const;
/** What a badge or button lies on: the page, a panel, a raised box, a hovered row. */
const SURFACES = [['app-bg'], ['panel-bg'], ['surface-0'], ['panel-bg', 'hover']];

type Rgba = [number, number, number, number];
type Tokens = (name: string) => Rgba;

function parse(value: string): Rgba {
  const hex = value.match(/^#([0-9a-f]{6})$/i)?.[1];
  if (hex) return [0, 2, 4].map((i) => parseInt(hex.slice(i, i + 2), 16)).concat(1) as Rgba;
  return value.match(/[\d.]+/g)!.map(Number) as Rgba;
}

/** One theme's tokens, with the accent's on top. */
function tokens(theme: string, accent: string): Tokens {
  const start = config.indexOf(`$${theme}-theme: (`);
  const map = config.slice(start, config.indexOf('\n);', start));
  const mode = config.indexOf(`'${theme}': (`, config.indexOf(`'${accent}': (`));
  const text = map + config.slice(mode, config.indexOf('),', mode));
  return (name) => parse(text.match(new RegExp(`'${name}':\\s*(#[0-9a-fA-F]{6}|rgba\\([^)]*\\))`))![1]);
}

const over = (top: Rgba, below: Rgba): Rgba =>
  [0, 1, 2].map((i) => top[i] * top[3] + below[i] * (1 - top[3])).concat(1) as Rgba;

/** `var(--x)` or `color-mix(in srgb, var(--x) N%, var(--y))`. */
function colour(value: string, token: Tokens): Rgba {
  const plain = value.match(/^var\(--([\w-]+)\)$/);
  if (plain) return token(plain[1]);
  const [, a, share, b] = value.match(/^color-mix\(in srgb, var\(--([\w-]+)\) (\d+)%, var\(--([\w-]+)\)\)$/)!;
  return over([...token(a).slice(0, 3), Number(share) / 100] as Rgba, token(b));
}

function contrast(a: Rgba, b: Rgba): number {
  const luminance = (c: Rgba) =>
    [0.2126, 0.7152, 0.0722].reduce((sum, weight, i) => {
      const s = c[i] / 255;
      return sum + weight * (s <= 0.04045 ? s / 12.92 : ((s + 0.055) / 1.055) ** 2.4);
    }, 0);
  const [hi, lo] = [luminance(a), luminance(b)].sort((x, y) => y - x);
  return (hi + 0.05) / (lo + 0.05);
}

/** The background and label colour of one tone's subtle look. */
function subtle(scss: string, selector: string, tone: string): {background: string; color: string} {
  const from = scss.indexOf(selector);
  expect(from, `${selector} not found`).toBeGreaterThanOrEqual(0);
  const block = scss.slice(scss.indexOf(`[data-appearance='subtle']`, from));
  const value = (property: string) =>
    block.match(new RegExp(`\\s${property}: ([^;]+);`))![1].replaceAll('#{$tone}', tone);
  return {background: value('background'), color: value('color')};
}

const BADGE_TONES = ['neutral', 'accent', 'success', 'warning', 'alert', 'info', 'danger'];
const BUTTON_TONES = ['danger', 'success', 'warning', 'info'];
const LOOKS = [
  ...BADGE_TONES.map((tone) => ({name: `badge ${tone}`, ...subtle(badge, `[data-tone='${tone}']`, tone)})),
  ...BUTTON_TONES.map((tone) => ({name: `button ${tone}`, ...subtle(button, `[data-variant='#{$tone}']`, tone)})),
];

describe('labels of subtle badges and buttons', () => {
  for (const theme of THEMES) {
    it.each(LOOKS)(`${theme}: $name reaches 4.5:1 on every surface`, ({background, color}) => {
      for (const accent of ACCENTS) {
        const token = tokens(theme, accent);
        for (const layers of SURFACES) {
          const surface = layers.map(token).reduce((below, top) => over(top, below));
          const ratio = contrast(colour(color, token), over(colour(background, token), surface));
          expect(ratio, `${accent} on ${layers.join(' + ')}: ${ratio.toFixed(2)}:1`).toBeGreaterThanOrEqual(4.5);
        }
      }
    });
  }
});

// Chromium paints a slider's track itself: in a dark theme it is dark
// (#3b3b3b), but it turns to the light theme's near-white one when the
// accent-color reaches less than 3:1 on the dark one.
describe('range sliders', () => {
  const SLIDERS: [string, string][] = [
    ['agent-settings/model-group.component.ts', '.temp-slider'],
    ['agent-settings/advanced-accordion.component.ts', '.form-range'],
    ['config-editor/config-editor.component.ts', '.form-range'],
  ];

  it.each(SLIDERS)('%s %s takes the slider accent', (file, selector) => {
    const source = read(`../../app/views/${file}`);
    const rule = source.slice(source.indexOf(`${selector} {`)).split('}')[0];
    expect(rule).toContain('accent-color: var(--range-accent);');
  });

  it.each(ACCENTS)('senate: the %s slider accent keeps the track dark', (accent) => {
    const senate = config.slice(config.indexOf('$senate-theme: ('));
    const [, share] = senate.match(/'range-accent':\s*'color-mix\(in srgb, var\(--accent-color\) (\d+)%, white\)'/)!;
    const mixed = over([...tokens('senate', accent)('accent-color').slice(0, 3), Number(share) / 100] as Rgba, [255, 255, 255, 1]);
    expect(contrast(mixed, parse('#3b3b3b'))).toBeGreaterThanOrEqual(3);
  });
});
