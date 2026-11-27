import {readFileSync, readdirSync, statSync} from 'node:fs';
import {fileURLToPath} from 'node:url';
import {dirname, join, relative} from 'node:path';
import {describe, expect, it} from 'vitest';

// The workbench panels and Chat History were written for a dark-only UI and
// painted their boxes with translucent black (`rgba(0, 0, 0, 0.2)`). On the
// light theme those became grey slabs with dark text on them. Every surface,
// text colour and line here must come from a theme token instead
// (`var(--surface-0)`, `var(--surface-sunken)`, `var(--hover)`,
// `color-mix(in srgb, var(--panel-bg) 80%, transparent)`, ...), so a panel
// follows both themes without anyone checking it by eye.
//
// Styles are read as text: jsdom resolves no custom properties.

const app = join(dirname(fileURLToPath(import.meta.url)), '..');
const ROOTS = [join(app, 'workbench'), join(app, 'views/chat-history')];

/** `background`, `color`, `border*` and `outline*` declarations. Shadows are
 *  not covered: a shadow is dark in both themes. */
const DECLARATION =
  /(?:^|[\s;{"'`])(background(?:-color)?|color|border(?:-[a-z-]+)?|outline(?:-color)?)\s*:\s*([^;{}]+)/g;

/** A colour written out instead of read from a token. */
const RAW_COLOUR = /#[0-9a-fA-F]{3,8}\b|\b(?:rgba?|hsla?|hwb|lab|lch|oklab|oklch)\(|\b(?:white|black)\b/;

/**
 * Data colours that are the same in both themes on purpose: the graph's
 * change states use the Okabe-Ito colour-blind-safe palette
 * (graph-timeline/graph-colors.ts, "intentionally NOT themed"), and its
 * legend repeats them. Nothing else belongs here.
 */
const DATA_COLOURS: Record<string, RegExp> = {
  'workbench/components/graph-timeline/graph-timeline.component.ts':
    /#0072B2|#E69F00|#D55E00|rgba\(213, 94, 0, 0\.4\)/g,
};

/** Raw colours in the colour declarations of one source text. */
export function rawColours(text: string, allowed?: RegExp): string[] {
  const found: string[] = [];
  text.split('\n').forEach((line, i) => {
    if (/^\s*(\/\/|\*|\/\*)/.test(line)) return; // comment lines
    for (const m of line.matchAll(DECLARATION)) {
      const value = allowed ? m[2].replace(allowed, '') : m[2];
      if (RAW_COLOUR.test(value)) found.push(`${i + 1}: ${m[1]}: ${m[2].trim()}`);
    }
  });
  return found;
}

function sources(dir: string, out: string[] = []): string[] {
  for (const name of readdirSync(dir)) {
    const full = join(dir, name);
    if (statSync(full).isDirectory()) sources(full, out);
    else if (/\.(ts|scss|css|html)$/.test(name) && !/\.spec\.ts$/.test(name)) out.push(full);
  }
  return out;
}

describe('workbench and Chat History colours come from theme tokens', () => {
  it('no background, text colour or border is a raw colour', () => {
    const offenders: string[] = [];
    for (const root of ROOTS) {
      for (const file of sources(root)) {
        const rel = relative(app, file);
        for (const hit of rawColours(readFileSync(file, 'utf8'), DATA_COLOURS[rel])) {
          offenders.push(`${rel}:${hit}`);
        }
      }
    }
    expect(
      offenders,
      `Use a theme token (cockpit/src/styles/README.md, "Token catalog"):\n${offenders.join('\n')}`,
    ).toEqual([]);
  });

  it('scans the panels it is meant to protect', () => {
    const files = ROOTS.flatMap((root) => sources(root)).map((f) => relative(app, f));
    for (const panel of [
      'workbench/components/agent-activity/agent-activity.component.ts',
      'workbench/components/request-viewer/request-viewer.component.ts',
      'workbench/components/memory-panel/memory-panel.component.ts',
      'workbench/components/db-table/db-table.component.ts',
      'workbench/components/graph-timeline/graph-timeline.component.ts',
      'workbench/layout/panel-header/panel-header.component.ts',
      'views/chat-history/chat-history.component.ts',
    ]) {
      expect(files, panel).toContain(panel);
    }
  });
});

describe('the raw-colour check itself', () => {
  it('catches the overlays the panels used to carry', () => {
    const old = [
      '      .entry-details {',
      '        background: rgba(0, 0, 0, 0.15);',
      '      }',
      '      .loading-overlay { background: rgba(17, 17, 27, 0.8); }',
      '      .tool-calls-section { border-top: 1px solid rgba(255, 255, 255, 0.1); }',
      '      .title-button:hover { background-color: #1e1e2e; }',
      '      .x { color: white; }',
    ].join('\n');
    expect(rawColours(old)).toEqual([
      '2: background: rgba(0, 0, 0, 0.15)',
      '4: background: rgba(17, 17, 27, 0.8)',
      '5: border-top: 1px solid rgba(255, 255, 255, 0.1)',
      '6: background-color: #1e1e2e',
      '7: color: white',
    ]);
  });

  it('accepts tokens, token mixes and keywords that are not colours', () => {
    const ok = [
      '        background: var(--surface-sunken);',
      '        background: color-mix(in srgb, var(--panel-bg) 80%, transparent);',
      '        color: color-mix(in srgb, var(--warning) 60%, var(--text-primary));',
      '        border: 1px solid var(--border-hairline);',
      '        border-radius: var(--radius-tag);',
      '        border-bottom: none;',
      '        background: transparent;',
      '        color: inherit;',
      '        box-shadow: var(--shadow-md);',
      '        <span class="arrow">&#9662;</span>',
    ].join('\n');
    expect(rawColours(ok)).toEqual([]);
  });

  it('lets a listed data colour through and nothing else on the same line', () => {
    const allowed = /#0072B2/g;
    expect(rawColours('  background: #0072B2;', allowed)).toEqual([]);
    expect(rawColours('  background: #0072B3;', allowed)).toEqual(['1: background: #0072B3']);
  });
});
