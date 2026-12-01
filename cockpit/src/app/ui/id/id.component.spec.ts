import {readFileSync, readdirSync, statSync} from 'node:fs';
import {fileURLToPath} from 'node:url';
import {dirname, join, relative} from 'node:path';
import {afterEach, beforeAll, beforeEach, describe, expect, it, vi} from 'vitest';
import {ɵresolveComponentResources} from '@angular/core';
import {ComponentFixture, TestBed} from '@angular/core/testing';
import {TranslocoTestingModule} from '@jsverse/transloco';

// The clipboard itself is covered by copy-text.spec.ts.
vi.mock('../copy-field/copy-text', () => ({copyText: vi.fn()}));
import {copyText} from '../copy-field/copy-text';
import {AppIdComponent} from './id.component';

const copyTextMock = vi.mocked(copyText);

const JOB_ID = 'd8e803ce-4b1f-4f0e-9d3a-6a1c2b7e5f90';

/**
 * Signal inputs cannot be bound in this pipeline (see expander.component.spec.ts),
 * so they are stubbed on the instance before the first render.
 */
function mount(inputs: Record<string, unknown>): {
  fixture: ComponentFixture<AppIdComponent>;
  el: HTMLElement;
} {
  TestBed.configureTestingModule({
    imports: [
      AppIdComponent,
      TranslocoTestingModule.forRoot({
        langs: {en: {common: {copy: 'Copy', copied: 'Copied'}}},
        translocoConfig: {availableLangs: ['en'], defaultLang: 'en'},
        preloadLangs: true,
      }),
    ],
  });
  const fixture = TestBed.createComponent(AppIdComponent);
  for (const [name, value] of Object.entries(inputs)) {
    Object.defineProperty(fixture.componentInstance, name, {value: () => value});
  }
  fixture.detectChanges();
  return {fixture, el: fixture.nativeElement as HTMLElement};
}

describe('AppIdComponent', () => {
  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });
  beforeEach(() => copyTextMock.mockReset());
  afterEach(() => vi.useRealTimers());

  it('renders a short ID whole, with no ellipsis of its own', () => {
    const {el} = mount({value: '141'});
    const value = el.querySelector('.app-id__value') as HTMLElement;
    expect(value.textContent).toBe('141');
    expect(el.textContent).not.toMatch(/\.\.\.|…/);
    expect(value.getAttribute('title')).toBe('141');
  });

  it('renders a UUID whole and leaves the shortening to the layout', () => {
    const {el} = mount({value: JOB_ID});
    const value = el.querySelector('.app-id__value') as HTMLElement;
    expect(value.textContent).toBe(JOB_ID);
    expect(value.getAttribute('title')).toBe(JOB_ID);
  });

  it('accepts a numeric ID', () => {
    const {el} = mount({value: 141});
    expect(el.querySelector('.app-id__value')?.textContent).toBe('141');
  });

  it('has no copy button and no link unless asked', () => {
    const {el} = mount({value: JOB_ID});
    expect(el.querySelector('.app-id__copy')).toBeNull();
    expect(el.querySelector('button')).toBeNull();
  });

  it('copies the full value and shows the check until the reset', async () => {
    vi.useFakeTimers();
    copyTextMock.mockResolvedValue(true);
    const {fixture, el} = mount({value: JOB_ID, copyable: true});
    const button = el.querySelector('.app-id__copy') as HTMLButtonElement;
    expect(button.getAttribute('aria-label')).toBe('Copy');

    await fixture.componentInstance.copy();
    fixture.detectChanges();

    expect(copyTextMock).toHaveBeenCalledWith(JOB_ID);
    expect(fixture.componentInstance.copied()).toBe(true);
    expect(button.getAttribute('aria-label')).toBe('Copied');
    expect(button.textContent?.trim()).toBe('check');

    vi.advanceTimersByTime(2500);
    expect(fixture.componentInstance.copied()).toBe(false);
  });

  it('stays on "Copy" when the clipboard refuses', async () => {
    copyTextMock.mockResolvedValue(false);
    const {fixture} = mount({value: JOB_ID, copyable: true});
    await fixture.componentInstance.copy();
    expect(fixture.componentInstance.copied()).toBe(false);
  });

  it('as a link, emits the full value and keeps the click to itself', () => {
    const {fixture, el} = mount({value: '141', link: true, hint: 'View request'});
    const opened: string[] = [];
    fixture.componentInstance.opened.subscribe((v) => opened.push(v));
    const outer = vi.fn();
    el.addEventListener('click', outer);

    const link = el.querySelector('button.app-id__value--link') as HTMLButtonElement;
    expect(link.textContent).toBe('141');
    expect(link.getAttribute('title')).toBe('141 · View request');
    link.click();

    expect(opened).toEqual(['141']);
    expect(outer).not.toHaveBeenCalled();
  });

  it('keeps a copy click away from the row it sits in', () => {
    copyTextMock.mockResolvedValue(true);
    const {el} = mount({value: JOB_ID, copyable: true});
    const outer = vi.fn();
    el.addEventListener('click', outer);
    (el.querySelector('.app-id__copy') as HTMLButtonElement).click();
    expect(copyTextMock).toHaveBeenCalledWith(JOB_ID);
    expect(outer).not.toHaveBeenCalled();
  });
});

// The workbench panels and Chat History used to cut IDs in their templates
// (`{{ id.slice(0, 8) }}...`), which put "..." after IDs that were complete.
// They show IDs through <app-id> now; this keeps the old pattern from returning.
describe('IDs in the workbench and Chat History', () => {
  const app = join(dirname(fileURLToPath(import.meta.url)), '../..');
  const roots = [join(app, 'workbench'), join(app, 'views/chat-history')];

  function sources(dir: string, out: string[] = []): string[] {
    for (const name of readdirSync(dir)) {
      const full = join(dir, name);
      if (statSync(full).isDirectory()) sources(full, out);
      else if (/\.(ts|html)$/.test(name) && !/\.spec\.ts$/.test(name)) out.push(full);
    }
    return out;
  }

  function hits(re: RegExp): string[] {
    const found: string[] = [];
    for (const root of roots) {
      for (const file of sources(root)) {
        readFileSync(file, 'utf8')
          .split('\n')
          .forEach((line, i) => {
            if (re.test(line)) found.push(`${relative(app, file)}:${i + 1}`);
          });
      }
    }
    return found;
  }

  it('no template appends its own ellipsis to an interpolated value', () => {
    const found = hits(/\}\}\s*(\.\.\.|…)/);
    expect(found, found.join('\n')).toEqual([]);
  });

  it('no template cuts an ID to a fixed number of characters', () => {
    const found = hits(/(?:_id|\bid|Id\([^)]*\))[!?]*\.slice\(0,\s*\d+\)/);
    expect(found, found.join('\n')).toEqual([]);
  });

  it('the three places that show IDs use the shared component', () => {
    for (const file of [
      'workbench/components/agent-activity/agent-activity.component.ts',
      'workbench/components/request-viewer/request-viewer.component.ts',
      'views/chat-history/chat-history.component.ts',
    ]) {
      expect(readFileSync(join(app, file), 'utf8'), file).toContain('<app-id');
    }
  });
});
