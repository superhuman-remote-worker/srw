import {afterEach, beforeAll, describe, expect, it} from 'vitest';
import {ɵresolveComponentResources} from '@angular/core';
import {ComponentFixture, TestBed} from '@angular/core/testing';
import {TranslocoService, TranslocoTestingModule} from '@jsverse/transloco';
import en from '../../../assets/i18n/en.json';
import {LegionLegendComponent} from './legion-legend.component';
import type {LegendEntry} from './legion-words';

const ENTRIES: LegendEntry[] = [
  {id: 'claude-opus-5-5', label: 'Claude Opus 5.5', maker: 'Anthropic', paint: 'var(--model-copper)'},
  {id: 'deepseek-v4.1-flash', label: 'DeepSeek V4.1 Flash', maker: 'DeepSeek', paint: '#3b82f6'},
  {id: 'none', label: 'model not known', maker: null, paint: 'var(--model-none)'},
];

describe('LegionLegendComponent', () => {
  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });

  afterEach(() => {
    TestBed.resetTestingModule();
    document.body.innerHTML = '';
  });

  async function mount(inputs: Record<string, unknown>): Promise<ComponentFixture<LegionLegendComponent>> {
    TestBed.overrideComponent(LegionLegendComponent, {set: {styleUrl: undefined, styleUrls: []}});
    TestBed.configureTestingModule({
      imports: [
        LegionLegendComponent,
        TranslocoTestingModule.forRoot({langs: {en}, translocoConfig: {availableLangs: ['en'], defaultLang: 'en'}}),
      ],
    });
    const transloco = TestBed.inject(TranslocoService);
    transloco.setTranslation(en, 'en');
    transloco.setActiveLang('en');
    const fixture = TestBed.createComponent(LegionLegendComponent);
    // Assigned rather than setInput(): this vitest pipeline drops signal-input metadata.
    const inst = fixture.componentInstance as unknown as Record<string, unknown>;
    for (const [k, v] of Object.entries(inputs)) inst[k] = () => v;
    document.body.appendChild(fixture.nativeElement);
    fixture.detectChanges();
    await fixture.whenStable();
    return fixture;
  }

  const button = (root: HTMLElement) => root.querySelector<HTMLButtonElement>('.legend-button')!;
  const text = (root: HTMLElement) => (root.textContent ?? '').replace(/\s+/g, ' ').trim();

  it('is a closed "i" button named Legend until it is clicked', async () => {
    const fixture = await mount({entries: ENTRIES});
    const root = fixture.nativeElement as HTMLElement;
    expect(button(root).getAttribute('aria-label')).toBe('Legend');
    expect(button(root).getAttribute('aria-expanded')).toBe('false');
    expect(root.querySelector('.legend-card')).toBeNull();
  });

  it('opens a card with the models in use and the three sentences; a second click closes it', async () => {
    const fixture = await mount({entries: ENTRIES});
    const root = fixture.nativeElement as HTMLElement;
    button(root).click();
    fixture.detectChanges();

    expect(button(root).getAttribute('aria-expanded')).toBe('true');
    const card = root.querySelector<HTMLElement>('.legend-card')!;
    expect(button(root).getAttribute('aria-controls')).toBe(card.id);
    const items = [...card.querySelectorAll('li')].map((li) => text(li));
    expect(items).toEqual(['Claude Opus 5.5 · Anthropic', 'DeepSeek V4.1 Flash · DeepSeek', 'model not known']);
    const swatches = [...card.querySelectorAll<HTMLElement>('.legend-swatch')].map((s) => s.style.background);
    expect(swatches[1]).toBe('rgb(59, 130, 246)');
    expect(text(card)).toContain('A ring: working, or waiting for you');
    expect(text(card)).toContain("The dot alone in a frame's first row is the project's officer.");
    expect(text(card)).toContain('One dot is one job, automation or session. Click a dot to open it.');

    button(root).click();
    fixture.detectChanges();
    expect(root.querySelector('.legend-card')).toBeNull();
  });

  it('closes with Escape and with a click elsewhere, not with a click inside', async () => {
    const fixture = await mount({entries: ENTRIES});
    const root = fixture.nativeElement as HTMLElement;
    button(root).click();
    fixture.detectChanges();

    root.querySelector<HTMLElement>('.legend-line')!.click();
    fixture.detectChanges();
    expect(root.querySelector('.legend-card')).not.toBeNull();

    document.dispatchEvent(new KeyboardEvent('keydown', {key: 'Escape'}));
    fixture.detectChanges();
    expect(root.querySelector('.legend-card')).toBeNull();

    button(root).click();
    fixture.detectChanges();
    document.body.click();
    fixture.detectChanges();
    expect(root.querySelector('.legend-card')).toBeNull();
  });

  it('opens at once where the page asks for it (the full view)', async () => {
    const fixture = await mount({entries: ENTRIES, initiallyOpen: true, placement: 'inline'});
    const root = fixture.nativeElement as HTMLElement;
    expect(root.querySelector('.legend-card')).not.toBeNull();
    expect(root.classList).toContain('legend--inline');
  });
});
