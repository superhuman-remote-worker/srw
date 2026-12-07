import {CUSTOM_ELEMENTS_SCHEMA, Pipe, signal, ɵresolveComponentResources} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {TranslocoService} from '@jsverse/transloco';
import {afterEach, beforeAll, beforeEach, describe, expect, it, vi} from 'vitest';
import {of, Subject, throwError} from 'rxjs';
import {AdminModelsService} from '../../../core/services/admin-models.service';
import {AdminProvidersService} from '../../../core/services/admin-providers.service';
import {AdminModelsCoordinatorService} from '../models/admin-models-coordinator.service';
import {AdminCatalogComponent, colorPatch} from './admin-catalog.component';
import {CatalogModel} from '../../../core/models/api.model';
import type {PresetOption} from '../../../ui/preset-chips';

/**
 * Admin → Models: a model's colour (legion view, § Model colour). The swatch
 * in the Display-label cell opens a dialog with a colour well, a hex field,
 * the eight default keys as chips and a "Default (<maker>)" chip. Save sends
 * `{color}` alone: the lower-case hex, the key, or null. A colour alone is no
 * admin edit of a Helm-managed row, so it asks no Helm question.
 */

function row(overrides: Partial<CatalogModel> = {}): CatalogModel {
  return {
    id: 'row-1',
    provider_kind: 'system',
    provider_ref: 'anthropic',
    model_id: 'claude-opus-5-5',
    served_model_id: null,
    display_label: 'Claude Opus 5.5',
    capabilities: ['chat', 'auxiliary'],
    family: 'claude-opus-5-5',
    context_window: null,
    resolved_context_window: 1_000_000,
    context_window_source: 'family_default',
    reasoning_level: null,
    params_json: null,
    enabled: true,
    seeded_from: null,
    notes: null,
    created_at: null,
    updated_at: null,
    client_protocol: null,
    color: null,
    maker: 'anthropic',
    default_color: 'copper',
    ...overrides,
  };
}

const models = {
  models: signal<CatalogModel[]>([]),
  families: signal(['default', 'claude-opus-5-5']),
  familyDefaults: signal<Record<string, number>>({}),
  loading: signal(false),
  loadModels: vi.fn(),
  loadFamilies: vi.fn(),
  detectFamily: vi.fn(() => of({family: 'default', source: 'fallback'})),
  createModel: vi.fn(() => of({} as never)),
  updateModel: vi.fn(() => of({} as never)),
  deleteModel: vi.fn(() => of({warning: null})),
  testModel: vi.fn(() => of({})),
};

const providers = {
  systemApiKeys: signal([{provider: 'anthropic'}]),
  systemEndpoints: signal([]),
  subscriptionAvailability: signal(null),
  loadSystemApiKeys: vi.fn(),
  loadSystemEndpoints: vi.fn(),
  loadSubscriptionAvailability: vi.fn(),
  discoverSystemEndpointModels: vi.fn(),
  importSubscriptionModels: vi.fn(),
};

@Pipe({name: 'transloco', standalone: true})
class TestTranslocoPipe {
  transform(key: string): string {
    return key;
  }
}

/** Echoes the key and its parameters, so a test can see what was named. */
function translate(key: string, params?: Record<string, unknown>): string {
  return params ? `${key} ${JSON.stringify(params)}` : key;
}

function setup() {
  TestBed.resetTestingModule();
  TestBed.configureTestingModule({
    imports: [AdminCatalogComponent],
    providers: [
      {provide: TranslocoService, useValue: {translate: vi.fn(translate)}},
      {provide: AdminModelsService, useValue: models},
      {provide: AdminProvidersService, useValue: providers},
      {provide: AdminModelsCoordinatorService, useValue: {discoverEndpoint$: new Subject<string>()}},
    ],
  });
  TestBed.overrideComponent(AdminCatalogComponent, {
    set: {imports: [TestTranslocoPipe], schemas: [CUSTOM_ELEMENTS_SCHEMA]},
  });
  const fixture = TestBed.createComponent(AdminCatalogComponent);
  fixture.detectChanges();
  return fixture;
}

describe('AdminCatalogComponent — model colour', () => {
  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });

  beforeEach(() => {
    vi.clearAllMocks();
    models.models.set([]);
  });

  afterEach(() => vi.restoreAllMocks());

  it('puts a swatch on every row an agent can run on, painted with its colour', () => {
    models.models.set([
      row(),
      row({id: 'row-2', model_id: 'gpt-6', color: '#3B82F6', maker: 'openai', default_color: 'grey'}),
      row({id: 'row-3', model_id: 'deepseek-v4', color: 'teal', maker: 'deepseek', default_color: 'lapis'}),
      row({id: 'row-4', model_id: 'te3', capabilities: ['embedding'], maker: 'openai', default_color: 'grey'}),
      row({id: 'row-5', model_id: 'tavily', capabilities: ['search'], maker: null, default_color: 'olive'}),
    ]);
    const fixture = setup();
    const swatches = (fixture.nativeElement as HTMLElement).querySelectorAll('[data-testid="color-swatch"]');
    expect(swatches.length).toBe(3);

    const component = fixture.componentInstance;
    const [opus, gpt, deepseek] = models.models();
    expect(component.rowColor(opus)).toBe('var(--model-copper)');
    expect(component.rowColor(gpt)).toBe('#3b82f6');
    expect(component.rowColor(deepseek)).toBe('var(--model-teal)');
    expect(component.colorLabel(opus)).toBe(
      'admin.catalog.color.default {"maker":"models.maker.anthropic"}',
    );
    expect(component.colorLabel(gpt)).toBe('#3b82f6');
    expect(component.colorLabel(deepseek)).toBe('models.color.teal');
  });

  it('opens on the stored choice, with the eight keys as chips drawn in the theme and a Default chip for the maker', () => {
    const fixture = setup();
    const component = fixture.componentInstance;
    component.openColor(row({color: 'lapis'}));
    expect(component.colorDraft()).toBe('lapis');
    expect(component.colorHexText()).toBe('');
    fixture.detectChanges();

    const chips = (fixture.nativeElement as HTMLElement).querySelector('[data-testid="color-presets"]') as
      | (HTMLElement & {options: readonly PresetOption[]; value: string; emptyLabel: string; emptySwatch: string})
      | null;
    expect(chips).not.toBeNull();
    expect(chips!.options.map((o) => o.value)).toEqual([
      'copper', 'lapis', 'grey', 'ink', 'teal', 'violet', 'mauve', 'olive',
    ]);
    expect(chips!.options.map((o) => o.swatch)).toEqual(
      ['copper', 'lapis', 'grey', 'ink', 'teal', 'violet', 'mauve', 'olive'].map((k) => `var(--model-${k})`),
    );
    expect(chips!.options[0].label).toBe('models.color.copper');
    expect(chips!.value).toBe('lapis');
    expect(chips!.emptyLabel).toBe('admin.catalog.color.default {"maker":"models.maker.anthropic"}');
    expect(chips!.emptySwatch).toBe('var(--model-copper)');

    component.openColor(row({color: '#3b82f6', maker: null, default_color: 'mauve'}));
    expect(component.colorHexText()).toBe('#3b82f6');
    expect(component.colorWellValue()).toBe('#3b82f6');
    expect(component.defaultColorLabel(component.colorRow()!)).toBe('admin.catalog.color.defaultUnknown');
  });

  it('sends nothing for an untouched dialog, and no colour from the add form or another edit', () => {
    const component = setup().componentInstance;
    component.openColor(row({color: 'teal'}));
    component.saveColor();
    expect(models.updateModel).not.toHaveBeenCalled();
    expect(component.colorRow()).toBeNull();

    // Picking the stored choice again is no change either.
    component.openColor(row({color: '#3b82f6'}));
    component.onColorHexText('#3B82F6');
    component.saveColor();
    expect(models.updateModel).not.toHaveBeenCalled();

    component.toggleEnabled(row(), false);
    expect(models.updateModel).toHaveBeenCalledExactlyOnceWith('row-1', {enabled: false});

    component.formProviderKey.set('system:anthropic');
    component.formModelId.set('claude-opus-5-5-api');
    component.formFamily.set('claude-opus-5-5');
    component.submit();
    expect(models.createModel).toHaveBeenCalledTimes(1);
    expect((models.createModel.mock.calls[0] as unknown[])[0]).not.toHaveProperty('color');
  });

  it('sends a hex from the well or the field as lower-case', () => {
    const component = setup().componentInstance;
    component.openColor(row());
    component.pickColorWell('#3B82F6');
    expect(component.colorHexText()).toBe('#3b82f6');
    component.saveColor();
    expect(models.updateModel).toHaveBeenCalledExactlyOnceWith('row-1', {color: '#3b82f6'});
    expect(component.colorRow()).toBeNull();

    models.updateModel.mockClear();
    component.openColor(row());
    component.onColorHexText('A1B2C3');
    expect(component.colorHexInvalid()).toBe(false);
    component.saveColor();
    expect(models.updateModel).toHaveBeenCalledExactlyOnceWith('row-1', {color: '#a1b2c3'});
  });

  it('sends a preset as its key, and clears an own colour from the field', () => {
    const component = setup().componentInstance;
    component.openColor(row({color: '#3b82f6'}));
    component.pickColorPreset('lapis');
    expect(component.colorHexText()).toBe('');
    component.saveColor();
    expect(models.updateModel).toHaveBeenCalledExactlyOnceWith('row-1', {color: 'lapis'});
  });

  it('sends null from the Default chip (reset to the maker default)', () => {
    const component = setup().componentInstance;
    component.openColor(row({color: 'teal'}));
    component.pickColorPreset('');
    expect(component.colorDraft()).toBeNull();
    component.saveColor();
    expect(models.updateModel).toHaveBeenCalledExactlyOnceWith('row-1', {color: null});
  });

  it('asks no Helm question for a colour change on a Helm-managed row', () => {
    const confirmSpy = vi.spyOn(window, 'confirm').mockReturnValue(false);
    const component = setup().componentInstance;
    const managed = row({managed_by_helm: true, source: 'helm'});

    component.openColor(managed);
    component.pickColorPreset('olive');
    component.saveColor();
    expect(confirmSpy).not.toHaveBeenCalled();
    expect(models.updateModel).toHaveBeenCalledExactlyOnceWith('row-1', {color: 'olive'});

    // Any other edit of the same row still asks.
    component.toggleEnabled(managed, false);
    expect(confirmSpy).toHaveBeenCalledTimes(1);
    expect(models.updateModel).toHaveBeenCalledTimes(1);
  });

  it('keeps the dialog open on a half-typed hex and sends nothing', () => {
    const fixture = setup();
    const component = fixture.componentInstance;
    component.openColor(row());
    component.onColorHexText('#3b8');
    expect(component.colorHexInvalid()).toBe(true);
    expect(component.colorDraft()).toBeNull();
    component.saveColor();
    expect(models.updateModel).not.toHaveBeenCalled();
    expect(component.colorError()).toBe('admin.catalog.color.invalidHex');
    fixture.detectChanges();
    expect(
      (fixture.nativeElement as HTMLElement).querySelector('[data-testid="color-error"]')?.textContent,
    ).toContain('admin.catalog.color.invalidHex');
  });

  it("keeps the dialog open with the server's refusal", () => {
    models.updateModel.mockReturnValueOnce(
      throwError(() => ({status: 422, error: {detail: [{msg: "String should match pattern"}]}})) as never,
    );
    const component = setup().componentInstance;
    component.openColor(row());
    component.pickColorPreset('ink');
    component.saveColor();
    expect(component.colorRow()?.id).toBe('row-1');
    expect(component.colorSaving()).toBe(false);
    expect(component.colorError()).toBe('String should match pattern');
  });
});

describe('colorPatch', () => {
  it('is null when nothing changed, else the colour alone', () => {
    expect(colorPatch(null, null)).toBeNull();
    expect(colorPatch(undefined, null)).toBeNull();
    expect(colorPatch('teal', 'teal')).toBeNull();
    expect(colorPatch('#3b82f6', '#3B82F6')).toBeNull();
    expect(colorPatch(null, 'teal')).toEqual({color: 'teal'});
    expect(colorPatch('teal', null)).toEqual({color: null});
    expect(colorPatch('teal', '#3B82F6')).toEqual({color: '#3b82f6'});
  });
});
