import {readFileSync} from 'node:fs';
import {fileURLToPath} from 'node:url';
import {dirname, join} from 'node:path';
import {describe, expect, it} from 'vitest';
import {MODEL_COLOR_KEYS} from '../../app/core/util/model-color';

const here = dirname(fileURLToPath(import.meta.url));
const scss = readFileSync(join(here, '_theme-config.scss'), 'utf8');

describe('_theme-config.scss ramp tokens', () => {
  it('defines cat-1..8 in BOTH theme maps (once each = twice total)', () => {
    for (let i = 1; i <= 8; i++) {
      const occurrences = scss.split(`'cat-${i}':`).length - 1;
      expect(occurrences, `--cat-${i} must appear in both theme maps`).toBe(2);
    }
  });
});

describe('_theme-config.scss derived tokens', () => {
  for (const token of ['ring', 'border-hairline', 'surface-sunken']) {
    it(`defines ${token} in BOTH theme maps`, () => {
      expect(scss.split(`'${token}':`).length - 1, `--${token} must appear in both maps`).toBe(2);
    });
  }
});

// The accent axis. The base maps must not carry accent tokens (a second
// source would silently win or lose on cascade order), every accent must
// exist for both modes, and the default must not be the danger red — that
// collision is the reason the axis exists.
describe('_theme-config.scss accent axis', () => {
  const ACCENT_TOKENS = ['accent-color', 'accent-hover', 'on-accent', 'user-bubble', 'user-bubble-text'];
  const ACCENTS = ['tyrian', 'porphyry', 'graphite'];
  const accentsStart = scss.indexOf('$accents: (');
  const base = scss.slice(0, accentsStart);
  const accents = scss.slice(accentsStart);

  function block(text: string, header: string): string {
    const start = text.indexOf(header);
    expect(start, `${header} not found`).toBeGreaterThanOrEqual(0);
    const end = text.indexOf('\n);', start);
    return text.slice(start, end);
  }
  function hexOf(text: string, token: string): string {
    const m = text.match(new RegExp(`'${token}':\\s*(#[0-9a-fA-F]{3,8})`));
    expect(m, `${token} not found`).not.toBeNull();
    return (m as RegExpMatchArray)[1].toLowerCase();
  }
  function accentBlock(accent: string, mode: string): string {
    const a = accents.indexOf(`'${accent}': (`);
    expect(a, `accent ${accent}`).toBeGreaterThanOrEqual(0);
    const m = accents.indexOf(`'${mode}': (`, a);
    const close = accents.indexOf('),', m);
    return accents.slice(m, close);
  }

  it('base theme maps carry no accent tokens', () => {
    for (const token of ACCENT_TOKENS) {
      expect(base.includes(`'${token}':`), `${token} must live in $accents only`).toBe(false);
    }
  });

  it('defines every accent for both modes with all five tokens', () => {
    for (const accent of ACCENTS) {
      for (const mode of ['travertine', 'senate']) {
        const b = accentBlock(accent, mode);
        for (const token of ACCENT_TOKENS) expect(b.includes(`'${token}':`), `${accent}/${mode}/${token}`).toBe(true);
      }
    }
  });

  it('defaults to tyrian, which differs from the danger red in both modes', () => {
    expect(scss).toMatch(/\$default-accent:\s*'tyrian'/);
    for (const [mode, header] of [['travertine', '$travertine-theme: ('], ['senate', '$senate-theme: (']]) {
      const danger = hexOf(block(base, header), 'danger');
      expect(hexOf(accentBlock('tyrian', mode), 'accent-color'), `${mode} accent equals danger`).not.toBe(danger);
    }
  });

  it('accent-dependent shadows derive from --accent-color instead of a red literal', () => {
    // The danger tints in the same maps are red by design; only the shadow
    // entries must follow the accent.
    for (const header of ['$travertine-theme: (', '$senate-theme: (']) {
      const b = block(base, header);
      expect(b).toMatch(/'shadow-glow':\s*'[^']*var\(--accent-color\)/);
      expect(b).not.toMatch(/'shadow-(glow|md)':\s*'[^']*rgba\(\s*(156, ?40, ?50|204, ?70, ?71)/);
    }
    expect(block(base, '$senate-theme: (')).toMatch(/'shadow-md':\s*'[^']*var\(--accent-color\)/);
  });
});

// The legion view's model colours and ring (§ Model colour, § What a dot
// says). WCAG 1.4.11 asks 3:1 for a part of a graphic against what it sits
// on; a legion dot or ring can sit on any of these four surfaces.
describe('_theme-config.scss model colours and the legion ring', () => {
  const SURFACES = ['app-bg', 'panel-bg', 'surface-0', 'surface-1'];
  const TOKENS = [...MODEL_COLOR_KEYS, 'none'].map((key) => `model-${key}`).concat('legion-ring');
  const MAPS = {travertine: '$travertine-theme: (', senate: '$senate-theme: ('};

  function themeMap(header: string): string {
    const start = scss.indexOf(header);
    expect(start, `${header} not found`).toBeGreaterThanOrEqual(0);
    return scss.slice(start, scss.indexOf('\n);', start));
  }

  /** A token's hex, following one `var(--other)` to a token of the same map. */
  function hexIn(map: string, token: string): string {
    const m = map.match(new RegExp(`'${token}':\\s*('var\\(--([a-z0-9-]+)\\)'|#[0-9a-fA-F]{6})`));
    expect(m, `${token} not found`).not.toBeNull();
    const [, value, ref] = m as RegExpMatchArray;
    return ref ? hexIn(map, ref) : value.toLowerCase();
  }

  /** WCAG 2.2 relative luminance and contrast ratio. */
  function luminance(hex: string): number {
    const channel = (i: number) => {
      const c = parseInt(hex.slice(i, i + 2), 16) / 255;
      return c <= 0.04045 ? c / 12.92 : ((c + 0.055) / 1.055) ** 2.4;
    };
    return 0.2126 * channel(1) + 0.7152 * channel(3) + 0.0722 * channel(5);
  }
  function contrast(a: string, b: string): number {
    const [hi, lo] = [luminance(a), luminance(b)].sort((x, y) => y - x);
    return (hi + 0.05) / (lo + 0.05);
  }

  it('defines every model token and the ring in BOTH theme maps', () => {
    for (const token of TOKENS) {
      expect(scss.split(`'${token}':`).length - 1, `--${token} must appear in both maps`).toBe(2);
    }
  });

  for (const [mode, header] of Object.entries(MAPS)) {
    it(`${mode}: every model token and the ring reach 3:1 on app-bg, panel-bg, surface-0 and surface-1`, () => {
      const map = themeMap(header);
      for (const token of TOKENS) {
        for (const surface of SURFACES) {
          const ratio = contrast(hexIn(map, token), hexIn(map, surface));
          expect(ratio, `${mode} --${token} on --${surface} is ${ratio.toFixed(2)}:1`).toBeGreaterThanOrEqual(3);
        }
      }
    });
  }

  it('the ring is the theme text colour', () => {
    for (const header of Object.values(MAPS)) {
      const map = themeMap(header);
      expect(hexIn(map, 'legion-ring')).toBe(hexIn(map, 'text-primary'));
    }
  });

  it('computes contrast as the spec does', () => {
    // Light copper on surface-0, and the ring on the dark frame fill.
    expect(contrast('#ae600f', '#ede4d2')).toBeCloseTo(3.71, 2);
    expect(contrast('#f4f2ee', '#24242c')).toBeCloseTo(13.77, 2);
  });
});
