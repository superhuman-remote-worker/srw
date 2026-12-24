import {CUSTOM_ELEMENTS_SCHEMA, Pipe, signal, ɵresolveComponentResources} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {TranslocoService} from '@jsverse/transloco';
import {afterEach, beforeAll, beforeEach, describe, expect, it, vi} from 'vitest';
import {of, Subject, throwError} from 'rxjs';
import {AdminModelsService} from '../../../core/services/admin-models.service';
import {AdminProvidersService} from '../../../core/services/admin-providers.service';
import {AdminModelsCoordinatorService} from '../models/admin-models-coordinator.service';
import {AdminCatalogComponent, pricingLabelOf, pricingModeOf} from './admin-catalog.component';
import {
  mergeRequestFields,
  mergeRowPrices,
  parseRequestFields,
  parseRowPrices,
  requestFieldsText,
  rowPricesDraft,
} from './admin-catalog.request-fields';
import {CatalogModel} from '../../../core/models/api.model';

/**
 * Admin → Models: a row's own request fields (`params_json.request_fields`) and
 * its own token price (`params_json.rate_usd_per_million_tokens`). The server
 * refuses what SRW fills in itself and warns about a setting it overrides; the
 * form shows both.
 */

const FAST = {service_tier: 'ultrafast'};
const PRICE = {input: 6, cached_input: 0.3, output: 30.5};

function row(overrides: Partial<CatalogModel> = {}): CatalogModel {
  return {
    id: 'row-1',
    provider_kind: 'system',
    provider_ref: 'openai',
    model_id: 'gpt-6.2-sol-ultrafast',
    served_model_id: 'gpt-6.2-sol',
    display_label: 'Sol ultrafast',
    capabilities: ['chat', 'auxiliary'],
    family: 'default',
    context_window: null,
    resolved_context_window: 400_000,
    context_window_source: 'family_default',
    reasoning_level: null,
    params_json: null,
    enabled: true,
    seeded_from: null,
    notes: null,
    created_at: null,
    updated_at: null,
    client_protocol: null,
    ...overrides,
  };
}

const models = {
  models: signal<CatalogModel[]>([]),
  families: signal(['default']),
  familyDefaults: signal<Record<string, number>>({}),
  loading: signal(false),
  loadModels: vi.fn(),
  loadFamilies: vi.fn(),
  detectFamily: vi.fn(() => of({family: 'default', source: 'fallback'})),
  createModel: vi.fn(),
  updateModel: vi.fn(),
  deleteModel: vi.fn(() => of({warning: null})),
  testModel: vi.fn(() => of({})),
};

const providers = {
  systemApiKeys: signal([{provider: 'openai'}]),
  systemEndpoints: signal([]),
  subscriptionAvailability: signal(null),
  loadSystemApiKeys: vi.fn(),
  loadSystemEndpoints: vi.fn(),
  loadSubscriptionAvailability: vi.fn(),
  discoverSystemEndpointModels: vi.fn(),
  importSubscriptionModels: vi.fn(),
};

function translate(key: string, params?: Record<string, unknown>): string {
  return params ? `${key} ${JSON.stringify(params)}` : key;
}

@Pipe({name: 'transloco', standalone: true})
class TestTranslocoPipe {
  transform(key: string, params?: Record<string, unknown>): string {
    return translate(key, params);
  }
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

describe('request fields in params_json', () => {
  it('reads what was typed: an object, or nothing', () => {
    expect(parseRequestFields('  ')).toEqual({ok: true, fields: null});
    expect(parseRequestFields('{}')).toEqual({ok: true, fields: null});
    expect(parseRequestFields('{"service_tier": "ultrafast"}')).toEqual({ok: true, fields: FAST});
  });

  it.each(['fast', '["speed"]', '3', 'null', '{"a": 1', '"x"'])('refuses %s', (text) => {
    expect(parseRequestFields(text)).toEqual({ok: false});
  });

  it('keeps every other key of the row, and goes back to null when nothing is left', () => {
    const params = {voice: 'marin', routing: {client_protocol: 'openai-chat'}};
    expect(mergeRequestFields(params, FAST)).toEqual({...params, request_fields: FAST});
    expect(mergeRequestFields({...params, request_fields: FAST}, null)).toEqual(params);
    expect(mergeRequestFields({request_fields: FAST}, null)).toBeNull();
    expect(params).not.toHaveProperty('request_fields');
  });

  it('shows the stored fields so that they read back the same', () => {
    const text = requestFieldsText({request_fields: {provider: {only: ['x'], allow_fallbacks: false}}});
    expect(text).toContain('\n');
    expect(parseRequestFields(text)).toEqual({
      ok: true,
      fields: {provider: {only: ['x'], allow_fallbacks: false}},
    });
    expect(requestFieldsText(null)).toBe('');
    expect(requestFieldsText({request_fields: {}})).toBe('');
  });
});

describe("a row's own price", () => {
  it('is a mode of its own, and wins over an OpenRouter id', () => {
    const params = {pricing_id: 'openai/gpt-6.2-sol', rate_usd_per_million_tokens: PRICE};
    expect(pricingModeOf(params)).toBe('own');
    expect(pricingLabelOf(params)).toBe('$6 / $30.5');
  });

  it('says so when a row with request fields has no price', () => {
    expect(pricingLabelOf({request_fields: FAST})).toBe('No price');
    expect(pricingLabelOf({request_fields: FAST, pricing_id: 'openai/x'})).toBe('openai/x');
    expect(pricingLabelOf({request_fields: {}})).toBe('Auto');
  });

  it('reads the typed prices; a cached or cache write price may be missing', () => {
    expect(parseRowPrices({input: ' 6 ', cachedInput: '0.3', cacheWrite: '', output: '30.5'})).toEqual(PRICE);
    expect(parseRowPrices({input: '0', cachedInput: '', cacheWrite: '', output: '0'})).toEqual({
      input: 0,
      output: 0,
    });
  });

  it.each([
    {input: '', cachedInput: '', cacheWrite: '', output: '3'},
    {input: '6', cachedInput: '', cacheWrite: '', output: ''},
    {input: '6', cachedInput: 'x', cacheWrite: '', output: '3'},
    {input: '-1', cachedInput: '', cacheWrite: '', output: '3'},
    {input: '1,000', cachedInput: '', cacheWrite: '', output: '3'},
    {input: '6', cachedInput: '0,3', cacheWrite: '', output: '3'},
  ])('refuses %o', (draft) => {
    expect(parseRowPrices(draft)).toBeNull();
  });

  it('replaces the OpenRouter id, and is removed by the other choices', () => {
    expect(mergeRowPrices({voice: 'v', pricing_id: 'x'}, PRICE)).toEqual({
      voice: 'v',
      rate_usd_per_million_tokens: PRICE,
    });
    expect(mergeRowPrices({rate_usd_per_million_tokens: PRICE}, null)).toBeNull();
    expect(rowPricesDraft({rate_usd_per_million_tokens: PRICE})).toEqual({
      input: '6',
      cachedInput: '0.3',
      cacheWrite: '',
      output: '30.5',
    });
  });
});

describe('AdminCatalogComponent — request fields', () => {
  beforeAll(async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });

  beforeEach(() => {
    vi.clearAllMocks();
    models.models.set([]);
    models.createModel.mockReturnValue(of(row({params_json: {request_fields: FAST}})));
    models.updateModel.mockReturnValue(of(row({params_json: {request_fields: FAST}})));
  });

  afterEach(() => vi.restoreAllMocks());

  function fill(component: AdminCatalogComponent) {
    component.formProviderKey.set('system:openai');
    component.formModelId.set('gpt-6.2-sol-ultrafast');
    component.formServedModelId.set('gpt-6.2-sol');
  }

  it('adds a row with the typed fields, and clears the field', () => {
    const component = setup().componentInstance;
    fill(component);
    component.formRequestFields.set('{"service_tier": "ultrafast"}');
    component.submit();
    expect(models.createModel.mock.calls[0][0].params_json).toEqual({request_fields: FAST});
    expect(component.formRequestFields()).toBe('');
  });

  it('sends nothing that is not a JSON object', () => {
    const component = setup().componentInstance;
    fill(component);
    component.formRequestFields.set('service_tier=ultrafast');
    component.submit();
    expect(models.createModel).not.toHaveBeenCalled();
    expect(component.formError()).toBe('admin.catalog.requestFields.notAnObject');
  });

  it("shows the server's refusal and keeps what was typed", () => {
    const refusal = "'stream' can't be a request field: SRW decides whether a call streams.";
    models.createModel.mockReturnValue(throwError(() => ({error: {detail: refusal}})));
    const component = setup().componentInstance;
    fill(component);
    component.formRequestFields.set('{"stream": false}');
    component.submit();
    expect(component.formError()).toBe(refusal);
    expect(component.formRequestFields()).toBe('{"stream": false}');
  });

  it('shows what the server warned about after adding, by its code', () => {
    models.createModel.mockReturnValue(
      of(
        row({
          request_fields_warnings: [
            {code: 'overrides_top_p', field: 'top_p', message: 'English top_p'},
            {code: 'no_price', field: '', message: 'English price'},
            {code: 'from_a_newer_server', field: 'x', message: 'A newer reason.'},
          ],
        }),
      ),
    );
    const fixture = setup();
    fill(fixture.componentInstance);
    fixture.componentInstance.formRequestFields.set('{"top_p": 1}');
    fixture.componentInstance.submit();
    fixture.detectChanges();
    const notice = fixture.nativeElement.querySelector('[data-testid="add-warnings"]') as HTMLElement;
    expect(notice.textContent).toContain('Sol ultrafast');
    expect(notice.textContent).toContain('admin.catalog.requestFields.warning.overrides_top_p {"field":"top_p"}');
    expect(notice.textContent).toContain('admin.catalog.requestFields.warning.no_price');
    expect(notice.textContent).toContain('A newer reason.');
    expect(notice.textContent).not.toContain('English');
  });

  it('offers the field only where a chat request is sent', () => {
    const fixture = setup();
    const component = fixture.componentInstance;
    component.formProviderKey.set('system:openai');
    fixture.detectChanges();
    const field = () => fixture.nativeElement.querySelector('[data-testid="form-request-fields"]');
    expect(field()).not.toBeNull();
    component.formRequestFields.set('{"a": 1}');
    component.formCapabilities.set(['embedding']);
    fixture.detectChanges();
    expect(field()).toBeNull();
    fill(component);
    component.submit();
    expect(models.createModel.mock.calls[0][0].params_json).toBeUndefined();
  });

  it('marks a row that has fields, with its warnings', () => {
    models.models.set([
      row(),
      row({
        id: 'row-2',
        request_fields: FAST,
        request_fields_warnings: [{code: 'no_price', field: '', message: 'm'}],
      }),
    ]);
    const el = setup().nativeElement as HTMLElement;
    const marks = el.querySelectorAll('[data-testid="request-fields-mark"]');
    expect(marks.length).toBe(1);
    expect(marks[0].getAttribute('title')).toContain('{"service_tier":"ultrafast"}');
    expect(marks[0].getAttribute('title')).toContain('admin.catalog.requestFields.warning.no_price');
  });

  it('edits the fields next to the keys the dialog does not show', () => {
    const stored = row({params_json: {pricing_id: 'openai/x', request_fields: FAST}});
    const component = setup().componentInstance;
    component.openEdit(stored);
    expect(JSON.parse(component.editRequestFields())).toEqual(FAST);
    component.editRequestFields.set('{"service_tier": "priority"}');
    component.saveEdit();
    expect(models.updateModel).toHaveBeenCalledWith('row-1', {
      params_json: {pricing_id: 'openai/x', request_fields: {service_tier: 'priority'}},
    });

    component.openEdit(stored);
    component.editRequestFields.set('');
    component.saveEdit();
    expect(models.updateModel).toHaveBeenLastCalledWith('row-1', {params_json: {pricing_id: 'openai/x'}});
  });

  it('writes nothing for fields left as they are, in whatever order they are stored', () => {
    const component = setup().componentInstance;
    component.openEdit(row({params_json: {request_fields: {b: 1, a: {d: 1, c: 2}}}}));
    component.saveEdit();
    expect(models.updateModel).not.toHaveBeenCalled();
    expect(component.editRow()).toBeNull();
  });

  it('changes a voice and the fields in one patch', () => {
    const component = setup().componentInstance;
    component.openEdit(row({capabilities: ['chat', 'tts'], params_json: {voice: 'alloy'}}));
    component.editVoice.set('marin');
    component.editRequestFields.set('{"tier": 2}');
    component.saveEdit();
    expect(models.updateModel).toHaveBeenCalledWith('row-1', {
      params_json: {voice: 'marin', request_fields: {tier: 2}},
    });
  });

  it('keeps the field on a row that has fields when its chat use is taken away', () => {
    // The server refuses that change because of the fields, so they must be
    // there to be removed.
    const component = setup().componentInstance;
    component.openEdit(row({params_json: {request_fields: FAST}}));
    component.editCapabilities.set(['embedding']);
    expect(component.editTakesRequestFields()).toBe(true);
    component.editRequestFields.set('');
    expect(component.editTakesRequestFields()).toBe(false);
    component.saveEdit();
    expect(models.updateModel).toHaveBeenCalledWith('row-1', {
      capabilities: ['embedding'],
      params_json: null,
    });
  });

  it('refuses text that is no JSON object before it asks the server', () => {
    const component = setup().componentInstance;
    component.openEdit(row());
    component.editRequestFields.set('{"a"');
    component.saveEdit();
    expect(models.updateModel).not.toHaveBeenCalled();
    expect(component.editError()).toBe('admin.catalog.requestFields.notAnObject');
  });

  it('stays open after a save the server warned about, and closes after any other', () => {
    const warned = row({
      params_json: {request_fields: {temperature: 0.1}},
      request_fields: {temperature: 0.1},
      request_fields_warnings: [{code: 'overrides_temperature', field: 'temperature', message: 'm'}],
    });
    models.updateModel.mockReturnValue(of(warned));
    const fixture = setup();
    const component = fixture.componentInstance;
    component.openEdit(row());
    component.editRequestFields.set('{"temperature": 0.1}');
    component.saveEdit();
    fixture.detectChanges();
    const text = fixture.nativeElement.querySelector('[data-testid="edit-request-fields-warnings"]').textContent;
    expect(text).toContain('admin.catalog.requestFields.warning.overrides_temperature {"field":"temperature"}');
    expect(fixture.nativeElement.querySelector('[data-testid="edit-saved"]')).not.toBeNull();

    // Another save of the same row, without a change to the fields.
    component.editLabel.set('Sol, low temperature');
    component.saveEdit();
    expect(models.updateModel).toHaveBeenLastCalledWith('row-1', {display_label: 'Sol, low temperature'});
    expect(component.editRow()).toBeNull();
  });

  it("saves the row's own price, and shows the server's refusal", () => {
    const component = setup().componentInstance;
    component.openPricing(row({params_json: {pricing_id: '', request_fields: FAST}}));
    component.onPricingModeChange('own');
    component.savePricing();
    expect(models.updateModel).not.toHaveBeenCalled();
    expect(component.pricingError()).toBe('admin.catalog.ownPrice.invalid');

    component.ownPrice.set({input: '6', cachedInput: '0.3', cacheWrite: '', output: '30.5'});
    component.savePricing();
    expect(models.updateModel).toHaveBeenCalledWith('row-1', {
      params_json: {request_fields: FAST, rate_usd_per_million_tokens: PRICE},
    });
    expect(component.pricingRow()).toBeNull();

    component.openPricing(row({params_json: {rate_usd_per_million_tokens: PRICE}}));
    expect(component.ownPrice().output).toBe('30.5');
    component.onPricingModeChange('auto');
    component.savePricing();
    expect(models.updateModel).toHaveBeenLastCalledWith('row-1', {params_json: null});
  });
});
