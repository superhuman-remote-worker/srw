import {readFileSync, readdirSync, statSync} from 'node:fs';
import {dirname, join, relative} from 'node:path';
import {fileURLToPath} from 'node:url';
import {Component, Input, WritableSignal, signal, ɵresolveComponentResources} from '@angular/core';
import {ComponentFixture, TestBed} from '@angular/core/testing';
import {beforeAll, describe, expect, it} from 'vitest';
import {AppPresetChipsComponent, PresetOption} from './preset-chips.component';

/**
 * Harness notes (see ui/multi-select spec): this vitest pipeline does not
 * compile signal inputs. The component's own inputs are seeded by replacing
 * the field with a plain `signal()` before the first change detection, and
 * app-chip is replaced by a stub with decorator inputs, which do bind, so the
 * specs can read what each chip was given.
 */
@Component({
  selector: 'app-chip',
  standalone: true,
  template: `
    <button type="button" [disabled]="disabled" [attr.aria-pressed]="selected" [attr.aria-label]="ariaLabel || null"
      [attr.data-tooltip]="appTooltip || null"><ng-content /></button>
  `,
})
class StubChip {
  @Input() size = '';
  @Input() selected = false;
  @Input() disabled = false;
  @Input() ariaLabel = '';
  @Input() appTooltip = '';
  @Input() tooltipPlacement = '';
}

const TOKENS: PresetOption[] = [
  {value: '65536', label: '64k', hint: '65,536'},
  {value: '131072', label: '128k', hint: '131,072'},
  {value: '1048576', label: '1M', hint: '1,048,576'},
];

type SeedableInput = 'options' | 'value' | 'emptyLabel' | 'emptyHint' | 'emptySwatch' | 'disabled' | 'ariaLabel';

interface Harness {
  fixture: ComponentFixture<AppPresetChipsComponent>;
  root: HTMLElement;
  picked: string[];
  set: <T>(key: SeedableInput, value: T) => void;
}

function render(inputs: Partial<Record<SeedableInput, unknown>> = {}): Harness {
  TestBed.resetTestingModule();
  TestBed.configureTestingModule({imports: [AppPresetChipsComponent]});
  // An override recompiles the component, so its stylesheet is dropped here
  // instead of being queued for a loader this pipeline does not have.
  TestBed.overrideComponent(AppPresetChipsComponent, {set: {imports: [StubChip], styleUrl: undefined}});
  const fixture = TestBed.createComponent(AppPresetChipsComponent);
  const component = fixture.componentInstance as unknown as Record<SeedableInput, WritableSignal<unknown>>;
  const seeded = {
    options: TOKENS,
    value: '',
    emptyLabel: '',
    emptyHint: '',
    emptySwatch: '',
    disabled: false,
    ariaLabel: '',
    ...inputs,
  };
  for (const [key, value] of Object.entries(seeded)) component[key as SeedableInput] = signal(value);

  const picked: string[] = [];
  fixture.componentInstance.picked.subscribe((value) => picked.push(value));
  fixture.detectChanges();
  return {
    fixture,
    root: fixture.nativeElement as HTMLElement,
    picked,
    set: (key, value) => {
      component[key].set(value);
      fixture.detectChanges();
    },
  };
}

const buttons = (h: Harness) => Array.from(h.root.querySelectorAll<HTMLButtonElement>('button'));
const labels = (h: Harness) => buttons(h).map((b) => b.textContent?.trim());
const pressed = (h: Harness) => buttons(h).filter((b) => b.getAttribute('aria-pressed') === 'true').map((b) => b.textContent?.trim());

describe('AppPresetChipsComponent', () => {
  beforeAll(async () => {
    // The real chip (imported before the override) uses an external styleUrl.
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });

  it('shows every preset as a button with its friendly label, without a click', () => {
    const h = render({ariaLabel: 'Context window presets'});
    expect(labels(h)).toEqual(['64k', '128k', '1M']);
    expect(h.root.getAttribute('role')).toBe('group');
    expect(h.root.getAttribute('aria-label')).toBe('Context window presets');
  });

  it('reports the exact value of the chosen preset, not its label', () => {
    const h = render();
    buttons(h)[2].click();
    expect(h.picked).toEqual(['1048576']);
  });

  it('gives the exact value as the tooltip and after the label in the spoken name', () => {
    const h = render();
    const oneM = buttons(h)[2];
    expect(oneM.getAttribute('data-tooltip')).toBe('1,048,576');
    expect(oneM.getAttribute('aria-label')).toBe('1M, 1,048,576');
  });

  it('leaves a preset without a hint to its visible text', () => {
    const h = render({options: [{value: 'ubuntu:24.04', label: 'ubuntu:24.04'}]});
    expect(buttons(h)[0].hasAttribute('aria-label')).toBe(false);
    expect(buttons(h)[0].hasAttribute('data-tooltip')).toBe(false);
  });

  it('presses the chip whose value is in the field and none for a custom value', () => {
    const h = render({value: '131072'});
    expect(pressed(h)).toEqual(['128k']);
    h.set('value', '200000');
    expect(pressed(h)).toEqual([]);
  });

  it('adds a first chip that empties the field when the empty state has a name', () => {
    const h = render({emptyLabel: 'Family default', emptyHint: '128,000'});
    expect(labels(h)).toEqual(['Family default', '64k', '128k', '1M']);
    expect(pressed(h)).toEqual(['Family default']);
    expect(buttons(h)[0].getAttribute('aria-label')).toBe('Family default, 128,000');

    h.set('value', '65536');
    expect(pressed(h)).toEqual(['64k']);
    buttons(h)[0].click();
    expect(h.picked).toEqual(['']);
  });

  it("draws a colour preset's swatch before its label, hidden from assistive technology", () => {
    const h = render({
      options: [
        {value: 'copper', label: 'Copper', swatch: 'var(--model-copper)'},
        {value: 'plain', label: 'Plain'},
      ],
      emptyLabel: 'Default (Anthropic)',
      emptySwatch: 'var(--model-copper)',
    });
    const swatches = buttons(h).map((b) => b.querySelector<HTMLElement>('.swatch'));
    expect(swatches[0]?.style.background).toBe('var(--model-copper)');
    expect(swatches[1]?.style.background).toBe('var(--model-copper)');
    expect(swatches[1]?.getAttribute('aria-hidden')).toBe('true');
    expect(swatches[2]).toBeNull();
    expect(labels(h)).toEqual(['Default (Anthropic)', 'Copper', 'Plain']);
  });

  it('disables every chip and reports nothing while disabled', () => {
    const h = render({disabled: true});
    expect(buttons(h).every((b) => b.disabled)).toBe(true);
    // A click that still reaches the chip's host (not its disabled button).
    h.root.querySelector('app-chip')!.dispatchEvent(new MouseEvent('click', {bubbles: true}));
    expect(h.picked).toEqual([]);
  });
});

describe('presets across the Cockpit', () => {
  it('no template offers presets through a datalist', () => {
    // Firefox shows no arrow for one and lists raw option labels: use app-preset-chips.
    const appRoot = join(dirname(fileURLToPath(import.meta.url)), '..', '..');
    const hits: string[] = [];
    const walk = (dir: string) => {
      for (const name of readdirSync(dir)) {
        const full = join(dir, name);
        if (statSync(full).isDirectory()) {
          if (name !== '_parked') walk(full);
        } else if (/\.(ts|html)$/.test(name) && !name.endsWith('.spec.ts')) {
          readFileSync(full, 'utf8').split('\n').forEach((line, i) => {
            if (/<datalist\b|\[attr\.list\]/.test(line)) hits.push(`${relative(appRoot, full)}:${i + 1}`);
          });
        }
      }
    };
    walk(appRoot);
    expect(hits).toEqual([]);
  });
});
