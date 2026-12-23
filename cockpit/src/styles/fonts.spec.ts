import {readFileSync, readdirSync} from 'node:fs';
import {dirname, join} from 'node:path';
import {fileURLToPath} from 'node:url';
import {afterEach, describe, expect, it, vi} from 'vitest';

const here = dirname(fileURLToPath(import.meta.url));
const read = (path: string) => readFileSync(join(here, path), 'utf8');

describe('fonts come with the Cockpit', () => {
  it('no page or stylesheet asks a Google server for a font', () => {
    const sheets = readdirSync(here, {recursive: true, encoding: 'utf8'})
      .filter((name) => name.endsWith('.scss'));
    expect(sheets).toContain('_fonts.scss');
    for (const path of ['../index.html', '../styles.scss', ...sheets]) {
      expect(read(path), path).not.toMatch(/googleapis|gstatic/);
    }
  });

  it('ships every family and weight the styles use', () => {
    const fonts = read('_fonts.scss');
    for (const [family, weights] of [
      ['cinzel', [500, 600, 700]],
      ['cormorant-garamond', [500, 600, 700]],
      ['inter', [400, 500, 600, 700]],
      ['jetbrains-mono', [400, 500, 600]],
    ] as const) {
      for (const weight of weights) expect(fonts).toContain(`@fontsource/${family}/${weight}`);
    }
    expect(fonts).toContain("font-family: 'Material Symbols Outlined'");
  });
});

describe('icons stay hidden until their font is there', () => {
  afterEach(() => {
    document.body.className = '';
    Reflect.deleteProperty(document, 'fonts');
    vi.useRealTimers();
  });

  it('waits for the stylesheet that declares the font', async () => {
    vi.useFakeTimers();
    const load = vi.fn().mockResolvedValue([]);
    Object.defineProperty(document, 'fonts', {value: {load}, configurable: true});
    const script = read('../index.html')
      .split('<script>')
      .find((part) => part.includes('fonts-loaded'))!
      .split('</script>')[0];
    new Function(script)();
    await vi.advanceTimersByTimeAsync(100);
    expect(document.body.classList.contains('fonts-loaded')).toBe(false);

    load.mockResolvedValue([{}]);
    const sheet = document.createElement('link');
    sheet.rel = 'stylesheet';
    document.head.append(sheet);
    sheet.dispatchEvent(new Event('load'));
    await vi.advanceTimersByTimeAsync(100);
    sheet.remove();
    expect(document.body.classList.contains('fonts-loaded')).toBe(true);
  });
});
